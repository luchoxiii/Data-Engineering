-- ============================================================================
-- Esquema T-SQL para Azure SQL Database (03-azure-data-factory)
-- ============================================================================

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'adf')
BEGIN
    EXEC('CREATE SCHEMA adf');
END;
GO

-- Tabla de staging para cargas parametrizadas desde ADLS Gen2
IF OBJECT_ID('adf.stg_sales', 'U') IS NULL
BEGIN
    CREATE TABLE adf.stg_sales (
        sale_id          NVARCHAR(50)   NOT NULL,
        sale_date        DATE           NOT NULL,
        region           NVARCHAR(50)   NOT NULL,
        store_code       NVARCHAR(30)   NOT NULL,
        product_sku      NVARCHAR(50)   NOT NULL,
        quantity         INT            NOT NULL,
        unit_price       DECIMAL(12, 2) NOT NULL,
        total_amount     AS (CAST(quantity * unit_price AS DECIMAL(14, 2))) PERSISTED,
        processing_date  DATE           NOT NULL,
        source_path      NVARCHAR(255)  NOT NULL,
        loaded_at_utc    DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME()
    );
END;
GO

-- Tabla destino curada con clave primaria para MERGE idempotente
IF OBJECT_ID('adf.sales_curated', 'U') IS NULL
BEGIN
    CREATE TABLE adf.sales_curated (
        sale_id          NVARCHAR(50)   NOT NULL PRIMARY KEY,
        sale_date        DATE           NOT NULL,
        region           NVARCHAR(50)   NOT NULL,
        store_code       NVARCHAR(30)   NOT NULL,
        product_sku      NVARCHAR(50)   NOT NULL,
        quantity         INT            NOT NULL CHECK (quantity > 0),
        unit_price       DECIMAL(12, 2) NOT NULL CHECK (unit_price > 0),
        total_amount     DECIMAL(14, 2) NOT NULL CHECK (total_amount >= 0),
        processing_date  DATE           NOT NULL,
        source_path      NVARCHAR(255)  NOT NULL,
        updated_at_utc   DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME()
    );
END;
GO

-- Tabla de auditoría de ejecuciones de Azure Data Factory
IF OBJECT_ID('adf.pipeline_runs', 'U') IS NULL
BEGIN
    CREATE TABLE adf.pipeline_runs (
        run_id            NVARCHAR(64)  NOT NULL PRIMARY KEY,
        pipeline_name     NVARCHAR(120) NOT NULL,
        processing_date   DATE          NOT NULL,
        source_path       NVARCHAR(255) NOT NULL,
        status            NVARCHAR(20)  NOT NULL CHECK (status IN ('RUNNING', 'SUCCEEDED', 'FAILED')),
        rows_read         INT           NOT NULL DEFAULT 0,
        rows_loaded       INT           NOT NULL DEFAULT 0,
        rows_quarantined  INT           NOT NULL DEFAULT 0,
        started_at_utc    DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME(),
        finished_at_utc   DATETIME2(3)  NULL,
        error_message     NVARCHAR(500) NULL
    );
END;
GO

-- Procedimiento almacenado idempotente (MERGE) invocado desde la actividad StoredProcedure de ADF
-- Deduplica por sale_id con ROW_NUMBER() para evitar el error 8672 de SQL Server ante re-ejecuciones.
CREATE OR ALTER PROCEDURE adf.usp_merge_sales_from_staging
    @processing_date DATE
AS
BEGIN
    SET NOCOUNT ON;

    WITH deduplicated_staging AS (
        SELECT
            sale_id, sale_date, region, store_code, product_sku,
            quantity, unit_price, total_amount, processing_date, source_path,
            ROW_NUMBER() OVER (PARTITION BY sale_id ORDER BY loaded_at_utc DESC) AS rn
        FROM adf.stg_sales
        WHERE processing_date = @processing_date
          AND quantity > 0
          AND unit_price > 0
    )
    MERGE adf.sales_curated AS tgt
    USING (
        SELECT
            sale_id, sale_date, region, store_code, product_sku,
            quantity, unit_price, total_amount, processing_date, source_path
        FROM deduplicated_staging
        WHERE rn = 1
    ) AS src
    ON tgt.sale_id = src.sale_id
    WHEN MATCHED THEN
        UPDATE SET
            tgt.sale_date       = src.sale_date,
            tgt.region          = src.region,
            tgt.store_code      = src.store_code,
            tgt.product_sku     = src.product_sku,
            tgt.quantity        = src.quantity,
            tgt.unit_price      = src.unit_price,
            tgt.total_amount    = src.total_amount,
            tgt.processing_date = src.processing_date,
            tgt.source_path     = src.source_path,
            tgt.updated_at_utc  = SYSUTCDATETIME()
    WHEN NOT MATCHED THEN
        INSERT (sale_id, sale_date, region, store_code, product_sku, quantity, unit_price, total_amount, processing_date, source_path)
        VALUES (src.sale_id, src.sale_date, src.region, src.store_code, src.product_sku, src.quantity, src.unit_price, src.total_amount, src.processing_date, src.source_path);
END;
GO
