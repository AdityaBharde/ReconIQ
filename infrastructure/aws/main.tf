terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.100.0"
    }
  }
}

variable "region" {
  type    = string
  default = "ap-south-1"
}
variable "account_id" {
  type = string
  validation {
    condition     = can(regex("^[0-9]{12}$", var.account_id))
    error_message = "Enter the target twelve-digit AWS account."
  }
}
variable "operator_arn" {
  default = ""
  type    = string
  validation {
    condition     = var.operator_arn == "" || can(regex("^arn:aws:iam::[0-9]{12}:(role|user)/.+$", var.operator_arn))
    error_message = "Use a specific IAM role or user ARN."
  }
}
variable "alert_email" {
  type      = string
  sensitive = true
  validation {
    condition     = can(regex("^[^@ ]+@[^@ ]+[.][^@ ]+$", var.alert_email))
    error_message = "Provide a budget notification email."
  }
}
variable "monthly_usd" {
  type    = number
  default = 5
  validation {
    condition     = var.monthly_usd > 0
    error_message = "Budget must be positive."
  }
}
provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]
}

resource "aws_s3_bucket" "lake" {
  bucket        = "reconiq-${var.account_id}-${var.region}"
  force_destroy = false
  tags          = { Project = "ReconIQ" }
}
resource "aws_s3_bucket_public_access_block" "lake" {
  bucket                  = aws_s3_bucket.lake.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
resource "aws_s3_bucket_ownership_controls" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule { object_ownership = "BucketOwnerEnforced" }
}
resource "aws_s3_bucket_server_side_encryption_configuration" "lake" {
  bucket = aws_s3_bucket.lake.id
  rule {
    apply_server_side_encryption_by_default { sse_algorithm = "AES256" }
  }
}
resource "aws_s3_bucket_versioning" "lake" {
  bucket = aws_s3_bucket.lake.id
  versioning_configuration { status = "Enabled" }
}
resource "aws_s3_bucket_policy" "tls" {
  bucket     = aws_s3_bucket.lake.id
  depends_on = [aws_s3_bucket_public_access_block.lake]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Deny"
      Principal = "*"
      Action    = "s3:*"
      Resource  = [aws_s3_bucket.lake.arn, "${aws_s3_bucket.lake.arn}/*"]
      Condition = { Bool = { "aws:SecureTransport" = "false" } }
    }]
  })
}
resource "aws_s3_object" "prefix" {
  for_each   = toset(["bronze", "silver", "gold", "quarantine", "checkpoints"])
  bucket     = aws_s3_bucket.lake.id
  key        = "${each.key}/"
  content    = ""
  depends_on = [aws_s3_bucket_server_side_encryption_configuration.lake, aws_s3_bucket_versioning.lake]
}
resource "aws_s3_bucket_lifecycle_configuration" "lake" {
  bucket     = aws_s3_bucket.lake.id
  depends_on = [aws_s3_bucket_versioning.lake]
  rule {
    id     = "remove-stale-versions-and-incomplete-uploads"
    status = "Enabled"
    filter {}
    abort_incomplete_multipart_upload { days_after_initiation = 2 }
    noncurrent_version_expiration { noncurrent_days = 30 }
  }
}
resource "aws_iam_role" "writer" {
  name = "reconiq-bronze-${var.region}"
  lifecycle {
    precondition {
      condition     = var.operator_arn == "" || startswith(var.operator_arn, "arn:aws:iam::${var.account_id}:")
      error_message = "The operator must belong to the target account."
    }
  }
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([local.github_trust], var.operator_arn == "" ? [] : [{
      Effect    = "Allow"
      Principal = { AWS = var.operator_arn }
      Action    = "sts:AssumeRole"
    }])
  })
}
resource "aws_iam_role_policy" "writer" {
  role = aws_iam_role.writer.id
  name = "bronze-and-checkpoints"
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Resource = aws_s3_bucket.lake.arn
        Action   = "s3:GetBucketLocation"
      },
      {
        Effect    = "Allow"
        Resource  = aws_s3_bucket.lake.arn
        Action    = "s3:ListBucket"
        Condition = { StringLike = { "s3:prefix" = ["bronze", "bronze/*", "checkpoints", "checkpoints/*"] } }
      },
      {
        Effect   = "Allow"
        Resource = [for prefix in ["bronze", "checkpoints"] : "${aws_s3_bucket.lake.arn}/${prefix}/*"]
        Action   = ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"]
      }
    ]
  })
}
resource "aws_budgets_budget" "monthly" {
  name         = "reconiq-account-${var.region}"
  budget_type  = "COST"
  time_unit    = "MONTHLY"
  limit_amount = tostring(var.monthly_usd)
  limit_unit   = "USD"
  dynamic "notification" {
    for_each = { ACTUAL = 80, FORECASTED = 100 }
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      notification_type          = notification.key
      subscriber_email_addresses = [var.alert_email]
    }
  }
}
output "bucket" { value = aws_s3_bucket.lake.id }
output "writer_role" { value = aws_iam_role.writer.arn }
output "region" { value = var.region }
