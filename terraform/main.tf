terraform {
  required_version = ">= 1.5"
  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }
}

provider "google" {
  project = var.project_id
  region  = var.region
}

# --- APIs -------------------------------------------------------------------
# Terraform will happily create a BigQuery dataset against a project whose API
# is disabled and fail confusingly. Enabling them explicitly, with the dependency
# wired, makes a fresh project work on the first apply.
resource "google_project_service" "required" {
  for_each = toset([
    "bigquery.googleapis.com",
    "storage.googleapis.com",
  ])
  service            = each.value
  disable_on_destroy = false
}

# --- The lake ---------------------------------------------------------------
resource "google_storage_bucket" "lake" {
  name     = var.bucket_name
  location = var.region

  # Everything in this bucket is derived from an immutable raw zone or is itself
  # the raw zone. Versioning guards against a bad job overwriting curated data.
  versioning { enabled = true }

  uniform_bucket_level_access = true

  # Raw payloads cool down rather than disappear.
  lifecycle_rule {
    condition {
      age            = var.raw_retention_days
      matches_prefix = ["raw/"]
    }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }

  # Old object versions are a safety net, not an archive.
  lifecycle_rule {
    condition {
      num_newer_versions = 3
    }
    action {
      type = "Delete"
    }
  }

  depends_on = [google_project_service.required]
}

# --- The warehouse ----------------------------------------------------------
# Two datasets, because they have different lifetimes and different audiences.
# navlake_raw holds external tables that point at the lake and are rebuilt by
# every load; navlake_analytics holds dbt's materialised models.
resource "google_bigquery_dataset" "raw" {
  dataset_id    = "navlake_raw"
  friendly_name = "navlake raw"
  description   = "External tables over curated Parquet in the lake. Rebuilt each load."
  location      = var.bq_location

  depends_on = [google_project_service.required]
}

resource "google_bigquery_dataset" "analytics" {
  dataset_id    = "navlake_analytics"
  friendly_name = "navlake analytics"
  description   = "dbt-materialised staging, intermediate and mart models."
  location      = var.bq_location

  depends_on = [google_project_service.required]
}

# --- Identity for the pipeline ---------------------------------------------
# A dedicated service account with exactly two grants. The pipeline reads and
# writes the lake and runs BigQuery jobs; it has no business doing anything else.
resource "google_service_account" "pipeline" {
  account_id   = "navlake-pipeline"
  display_name = "navlake pipeline"
  description  = "Runs the Spark transform and the dbt build."
}

resource "google_storage_bucket_iam_member" "pipeline_lake" {
  bucket = google_storage_bucket.lake.name
  role   = "roles/storage.objectAdmin"
  member = "serviceAccount:${google_service_account.pipeline.email}"
}

# Dataset-level rather than project-level: the pipeline can edit its own two
# datasets and nothing else in the project.
resource "google_bigquery_dataset_iam_member" "pipeline_raw" {
  dataset_id = google_bigquery_dataset.raw.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_bigquery_dataset_iam_member" "pipeline_analytics" {
  dataset_id = google_bigquery_dataset.analytics.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = "serviceAccount:${google_service_account.pipeline.email}"
}

# Running a query is a project-level permission, separate from touching data.
resource "google_project_iam_member" "pipeline_jobuser" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.pipeline.email}"
}
