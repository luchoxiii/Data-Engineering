-- ============================================================================
-- Esquema T-SQL para Azure SQL Database (03-azure-data-factory)
-- Diseñado para ELT tolerante en staging + cuarentena + MERGE idempotente
-- ============================================================================

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'adf')
BEGIN
    EXEC('CREATE SCHEMA adf');
END;
GO

-- 1. Tabla de staging tolerante (NVARCHAR nullable) para recibir CSV crudos desde ADF sin fallar
--    ante filas malformadas (ej. fechas inválidas o campos vacíos), delegando la cuarentena al SP.
IF OBJECT_ID('adf.stg_sales', 'U') IS NULL
BEGIN
    CREATE TABLE adf.stg_sales (
        sale_id          NVARCHAR(100)  NULL,
        sale_date        NVARCHAR(50)   NULL,
        region           NVARCHAR(100)  NULL,
        store_code       NVARCHAR(100)  NULL,
        product_sku      NVARCHAR(100)  NULL,
        quantity         NVARCHAR(50)   NULL,
        unit_price       NVARCHAR(50)   NULL,
        processing_date  DATE           NOT NULL,
        source_path      NVARCHAR(255)  NOT NULL,
        loaded_at_utc    DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME()
    );
END;
GO

-- 2. Tabla de cuarentena para filas rechazadas por reglas de calidad en Azure SQL
IF OBJECT_ID('adf.sales_quarantine', 'U') IS NULL
BEGIN
    CREATE TABLE adf.sales_quarantine (
        quarantine_id    BIGINT IDENTITY(1,1) NOT NULL PRIMARY KEY,
        run_id           NVARCHAR(64)   NOT NULL,
        processing_date  DATE           NOT NULL,
        source_path      NVARCHAR(255)  NOT NULL,
        sale_id          NVARCHAR(100)  NULL,
        sale_date        NVARCHAR(50)   NULL,
        region           NVARCHAR(100)  NULL,
        store_code       NVARCHAR(100)  NULL,
        product_sku      NVARCHAR(100)  NULL,
        quantity         NVARCHAR(50)   NULL,
        unit_price       NVARCHAR(50)   NULL,
        rejection_reason NVARCHAR(500)  NOT NULL,
        quarantined_utc  DATETIME2(3)   NOT NULL DEFAULT SYSUTCDATETIME()
    );
END;
GO

-- 3. Tabla destino curada con clave primaria para MERGE idempotente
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

-- 4. Tabla de auditoría de ejecuciones de Azure Data Factory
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

-- 5. Procedimiento almacenado idempotente (Calidad -> Cuarentena -> MERGE -> Auditoría)
--    Invocado desde la actividad SqlServerStoredProcedure de Azure Data Factory.
CREATE OR ALTER PROCEDURE adf.usp_merge_sales_from_staging
    @processing_date DATE,
    @run_id          NVARCHAR(64)  = NULL,
    @source_path     NVARCHAR(255) = NULL
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;

    DECLARE @effective_run_id NVARCHAR(64) = COALESCE(NULLIF(LTRIM(RTRIM(@run_id)), ''), CONVERT(NVARCHAR(64), NEWID()));
    DECLARE @effective_source NVARCHAR(255) = COALESCE(NULLIF(LTRIM(RTRIM(@source_path)), ''), CONCAT('raw/sales/processing_date=', CONVERT(NVARCHAR(10), @processing_date, 23)));
    DECLARE @started_utc DATETIME2(3) = SYSUTCDATETIME();
    DECLARE @rows_read INT = 0;
    DECLARE @rows_quarantined INT = 0;
    DECLARE @rows_loaded INT = 0;

    BEGIN TRY
        BEGIN TRANSACTION;

        SELECT @rows_read = COUNT(*)
        FROM adf.stg_sales
        WHERE processing_date = @processing_date;

        -- Limpiar cuarentena previa de la misma fecha para garantizar idempotencia en re-ejecuciones
        DELETE FROM adf.sales_quarantine
        WHERE processing_date = @processing_date;

        -- Aislar filas inválidas (nulos, fecha inválida, cantidad/precio <= 0, overflow de total_amount o longitudes fuera de límite)
        INSERT INTO adf.sales_quarantine (
            run_id, processing_date, source_path,
            sale_id, sale_date, region, store_code, product_sku, quantity, unit_price,
            rejection_reason
        )
        SELECT
            @effective_run_id,
            s.processing_date,
            s.source_path,
            s.sale_id,
            s.sale_date,
            s.region,
            s.store_code,
            s.product_sku,
            s.quantity,
            s.unit_price,
            STUFF(
                CONCAT(
                    CASE WHEN NULLIF(LTRIM(RTRIM(s.sale_id)), '') IS NULL OR LEN(LTRIM(RTRIM(s.sale_id))) > 50 THEN ';invalid_sale_id' ELSE '' END,
                    CASE WHEN TRY_CONVERT(DATE, LTRIM(RTRIM(s.sale_date)), 23) IS NULL THEN ';invalid_sale_date' ELSE '' END,
                    CASE WHEN NULLIF(LTRIM(RTRIM(s.region)), '') IS NULL OR LEN(LTRIM(RTRIM(s.region))) > 50 THEN ';invalid_region' ELSE '' END,
                    CASE WHEN NULLIF(LTRIM(RTRIM(s.store_code)), '') IS NULL OR LEN(LTRIM(RTRIM(s.store_code))) > 30 THEN ';invalid_store_code' ELSE '' END,
                    CASE WHEN NULLIF(LTRIM(RTRIM(s.product_sku)), '') IS NULL OR LEN(LTRIM(RTRIM(s.product_sku))) > 50 THEN ';invalid_product_sku' ELSE '' END,
                    CASE WHEN TRY_CAST(LTRIM(RTRIM(s.quantity)) AS INT) IS NULL OR TRY_CAST(LTRIM(RTRIM(s.quantity)) AS INT) <= 0 THEN ';invalid_quantity' ELSE '' END,
                    CASE WHEN TRY_CAST(LTRIM(RTRIM(s.unit_price)) AS DECIMAL(12, 2)) IS NULL OR TRY_CAST(LTRIM(RTRIM(s.unit_price)) AS DECIMAL(12, 2)) <= 0 THEN ';invalid_unit_price' ELSE '' END,
                    CASE
                        WHEN TRY_CAST(LTRIM(RTRIM(s.quantity)) AS INT) > 0
                         AND TRY_CAST(LTRIM(RTRIM(s.unit_price)) AS DECIMAL(12, 2)) > 0
                         AND TRY_CAST(
                                CAST(TRY_CAST(LTRIM(RTRIM(s.quantity)) AS BIGINT) AS DECIMAL(38, 0))
                                * TRY_CAST(LTRIM(RTRIM(s.unit_price)) AS DECIMAL(12, 2))
                             AS DECIMAL(14, 2)
                             ) IS NULL
                        THEN ';total_amount_overflow'
                        ELSE ''
                    END
                ), 1, 1, ''
            )
        FROM adf.stg_sales AS s
        WHERE s.processing_date = @processing_date
          AND (
              NULLIF(LTRIM(RTRIM(s.sale_id)), '') IS NULL OR LEN(LTRIM(RTRIM(s.sale_id))) > 50
              OR TRY_CONVERT(DATE, LTRIM(RTRIM(s.sale_date)), 23) IS NULL
              OR NULLIF(LTRIM(RTRIM(s.region)), '') IS NULL OR LEN(LTRIM(RTRIM(s.region))) > 50
              OR NULLIF(LTRIM(RTRIM(s.store_code)), '') IS NULL OR LEN(LTRIM(RTRIM(s.store_code))) > 30
              OR NULLIF(LTRIM(RTRIM(s.product_sku)), '') IS NULL OR LEN(LTRIM(RTRIM(s.product_sku))) > 50
              OR TRY_CAST(LTRIM(RTRIM(s.quantity)) AS INT) IS NULL OR TRY_CAST(LTRIM(RTRIM(s.quantity)) AS INT) <= 0
              OR TRY_CAST(LTRIM(RTRIM(s.unit_price)) AS DECIMAL(12, 2)) IS NULL OR TRY_CAST(LTRIM(RTRIM(s.unit_price)) AS DECIMAL(12, 2)) <= 0
              OR (
                  TRY_CAST(LTRIM(RTRIM(s.quantity)) AS INT) > 0
                  AND TRY_CAST(LTRIM(RTRIM(s.unit_price)) AS DECIMAL(12, 2)) > 0
                  AND TRY_CAST(
                        CAST(TRY_CAST(LTRIM(RTRIM(s.quantity)) AS BIGINT) AS DECIMAL(38, 0))
                        * TRY_CAST(LTRIM(RTRIM(s.unit_price)) AS DECIMAL(12, 2))
                      AS DECIMAL(14, 2)
                      ) IS NULL
              )
          );

        SET @rows_quarantined = @@ROWCOUNT;

        -- Deduplicar registros válidos por sale_id con ROW_NUMBER() (evita error 8672 de SQL Server)
        -- Usa aritmética DECIMAL(38, 0) + TRY_CAST a DECIMAL(14, 2) para evitar desbordamiento aritmético (Error 8115)
        ;WITH clean_staging AS (
            SELECT
                UPPER(LTRIM(RTRIM(sale_id)))                                               AS sale_id,
                TRY_CONVERT(DATE, LTRIM(RTRIM(sale_date)), 23)                             AS sale_date,
                CONCAT(UPPER(LEFT(LTRIM(RTRIM(region)), 1)), LOWER(SUBSTRING(LTRIM(RTRIM(region)), 2, 50))) AS region,
                UPPER(LTRIM(RTRIM(store_code)))                                            AS store_code,
                UPPER(LTRIM(RTRIM(product_sku)))                                           AS product_sku,
                TRY_CAST(LTRIM(RTRIM(quantity)) AS INT)                                    AS quantity,
                TRY_CAST(LTRIM(RTRIM(unit_price)) AS DECIMAL(12, 2))                       AS unit_price,
                TRY_CAST(
                    CAST(TRY_CAST(LTRIM(RTRIM(quantity)) AS BIGINT) AS DECIMAL(38, 0))
                    * TRY_CAST(LTRIM(RTRIM(unit_price)) AS DECIMAL(12, 2))
                    AS DECIMAL(14, 2)
                )                                                                          AS total_amount,
                processing_date,
                source_path,
                ROW_NUMBER() OVER (
                    PARTITION BY UPPER(LTRIM(RTRIM(sale_id)))
                    ORDER BY TRY_CONVERT(DATE, LTRIM(RTRIM(sale_date)), 23) DESC, loaded_at_utc DESC
                ) AS rn
            FROM adf.stg_sales
            WHERE processing_date = @processing_date
              AND NULLIF(LTRIM(RTRIM(sale_id)), '') IS NOT NULL AND LEN(LTRIM(RTRIM(sale_id))) <= 50
              AND TRY_CONVERT(DATE, LTRIM(RTRIM(sale_date)), 23) IS NOT NULL
              AND NULLIF(LTRIM(RTRIM(region)), '') IS NOT NULL AND LEN(LTRIM(RTRIM(region))) <= 50
              AND NULLIF(LTRIM(RTRIM(store_code)), '') IS NOT NULL AND LEN(LTRIM(RTRIM(store_code))) <= 30
              AND NULLIF(LTRIM(RTRIM(product_sku)), '') IS NOT NULL AND LEN(LTRIM(RTRIM(product_sku))) <= 50
              AND TRY_CAST(LTRIM(RTRIM(quantity)) AS INT) > 0
              AND TRY_CAST(LTRIM(RTRIM(unit_price)) AS DECIMAL(12, 2)) > 0
              AND TRY_CAST(
                    CAST(TRY_CAST(LTRIM(RTRIM(quantity)) AS BIGINT) AS DECIMAL(38, 0))
                    * TRY_CAST(LTRIM(RTRIM(unit_price)) AS DECIMAL(12, 2))
                    AS DECIMAL(14, 2)
                  ) IS NOT NULL
        )
        MERGE adf.sales_curated AS tgt
        USING (
            SELECT
                sale_id, sale_date, region, store_code, product_sku,
                quantity, unit_price, total_amount, processing_date, source_path
            FROM clean_staging
            WHERE rn = 1
        ) AS src
        ON tgt.sale_id = src.sale_id
        WHEN MATCHED AND (
            src.processing_date > tgt.processing_date
            OR (src.processing_date = tgt.processing_date AND src.sale_date >= tgt.sale_date)
        ) THEN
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

        SET @rows_loaded = @@ROWCOUNT;

        -- Registrar auditoría de ejecución en adf.pipeline_runs (idempotente por run_id)
        MERGE adf.pipeline_runs AS tgt
        USING (SELECT @effective_run_id AS run_id) AS src
        ON tgt.run_id = src.run_id
        WHEN MATCHED THEN
            UPDATE SET
                status           = 'SUCCEEDED',
                rows_read        = @rows_read,
                rows_loaded      = @rows_loaded,
                rows_quarantined = @rows_quarantined,
                finished_at_utc  = SYSUTCDATETIME(),
                error_message    = NULL
        WHEN NOT MATCHED THEN
            INSERT (run_id, pipeline_name, processing_date, source_path, status, rows_read, rows_loaded, rows_quarantined, started_at_utc, finished_at_utc)
            VALUES (@effective_run_id, 'pl_ingest_sales_to_sql', @processing_date, @effective_source, 'SUCCEEDED', @rows_read, @rows_loaded, @rows_quarantined, @started_utc, SYSUTCDATETIME());

        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        DECLARE @err NVARCHAR(500) = LEFT(ERROR_MESSAGE(), 500);
        MERGE adf.pipeline_runs AS tgt
        USING (SELECT @effective_run_id AS run_id) AS src
        ON tgt.run_id = src.run_id
        WHEN MATCHED THEN
            UPDATE SET status = 'FAILED', finished_at_utc = SYSUTCDATETIME(), error_message = @err
        WHEN NOT MATCHED THEN
            INSERT (run_id, pipeline_name, processing_date, source_path, status, rows_read, rows_loaded, rows_quarantined, started_at_utc, finished_at_utc, error_message)
            VALUES (@effective_run_id, 'pl_ingest_sales_to_sql', @processing_date, @effective_source, 'FAILED', @rows_read, 0, @rows_quarantined, @started_utc, SYSUTCDATETIME(), @err);
        THROW;
    END CATCH;
END;
GO
