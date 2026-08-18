variable "project_id" {
  description = "GCP project that will own the lake and the warehouse."
  type        = string
}

variable "region" {
  description = "Region for the bucket. Keep it near the data and the user."
  type        = string
  default     = "asia-south1"
}

variable "bq_location" {
  description = <<-EOT
    BigQuery dataset location. This must be compatible with the bucket's region:
    BigQuery cannot read an external table from a bucket in a different location,
    and the error it gives when you try is not obvious. Keeping both in
    asia-south1 avoids the whole class of problem.
  EOT
  type        = string
  default     = "asia-south1"
}

variable "bucket_name" {
  description = "Globally unique GCS bucket name for the lake."
  type        = string
}

variable "raw_retention_days" {
  description = <<-EOT
    Days before raw payloads move to cheaper storage. The raw zone is the thing
    you cannot regenerate -- the API only ever serves *current* history -- so it
    is never deleted, only cooled.
  EOT
  type        = number
  default     = 30
}
