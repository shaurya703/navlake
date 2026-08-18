output "bucket" {
  description = "Set this as GCS_BUCKET."
  value       = google_storage_bucket.lake.name
}

output "service_account_email" {
  value = google_service_account.pipeline.email
}

output "env_exports" {
  description = "Paste these into your shell to point the pipeline at this infrastructure."
  value       = <<-EOT
    export NAVLAKE_ENV=gcp
    export GCP_PROJECT=${var.project_id}
    export GCS_BUCKET=${google_storage_bucket.lake.name}
    export BQ_LOCATION=${var.bq_location}
  EOT
}
