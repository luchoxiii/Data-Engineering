module "aws_lakehouse" {
  source      = "./modules/aws_lakehouse"
  environment = var.environment
  bucket_name = var.aws_bucket_name
}

module "azure_lakehouse" {
  source               = "./modules/azure_lakehouse"
  environment          = var.environment
  location             = var.azure_location
  resource_group_name  = var.azure_resource_group_name
  storage_account_name = var.azure_storage_account_name
}

module "gcp_lakehouse" {
  source      = "./modules/gcp_lakehouse"
  environment = var.environment
  project_id  = var.gcp_project_id
  region      = var.gcp_region
  bucket_name = var.gcp_bucket_name
}

module "governance_catalog" {
  source            = "./modules/governance_catalog"
  environment       = var.environment
  catalog_name      = var.catalog_name
  aws_bucket_arn    = module.aws_lakehouse.bucket_arn
  aws_iam_role_arn  = module.aws_lakehouse.lakehouse_role_arn
  azure_adls_uri    = module.azure_lakehouse.adls_dfs_uri
  gcp_gcs_uri       = module.gcp_lakehouse.gcs_bucket_uri
  gcp_sa_email      = module.gcp_lakehouse.service_account_email
}
