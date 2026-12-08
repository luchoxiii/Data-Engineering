# Módulo GCP Lakehouse: GCS con Uniform Bucket-Level Access, prevención pública forzada y SA least-privilege.

variable "environment" { type = string }
variable "project_id" { type = string }
variable "region" { type = string }
variable "bucket_name" { type = string }

resource "google_storage_bucket" "lakehouse" {
  name                        = var.bucket_name
  project                     = var.project_id
  location                    = var.region
  storage_class               = "STANDARD"
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = false

  versioning {
    enabled = true
  }

  lifecycle_rule {
    condition {
      age            = 90
      matches_prefix = ["bronze/"]
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  labels = {
    environment = var.environment
    platform    = "multicloud-lakehouse"
    managed_by  = "terraform"
  }
}

resource "google_service_account" "lakehouse_sa" {
  account_id   = "sa-lakehouse-${var.environment}"
  display_name = "Multi-Cloud Lakehouse Least-Privilege Service Account"
  project      = var.project_id
}

resource "google_storage_bucket_iam_member" "lakehouse_object_user" {
  bucket = google_storage_bucket.lakehouse.name
  role   = "roles/storage.objectUser"
  member = "serviceAccount:${google_service_account.lakehouse_sa.email}"
}

output "gcs_bucket_uri" { value = "gs://${google_storage_bucket.lakehouse.name}/" }
output "service_account_email" { value = google_service_account.lakehouse_sa.email }
