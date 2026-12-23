mock_provider "aws" {}

variables {
  account_id   = "123456789012"
  operator_arn = "arn:aws:iam::123456789012:role/demo"
  alert_email  = "demo@example.org"
}

run "lake_controls" {
  command = plan
  assert {
    condition     = length(aws_s3_object.prefix) == 5 && aws_s3_bucket_public_access_block.lake.block_public_acls && aws_s3_bucket_public_access_block.lake.block_public_policy && aws_s3_bucket_public_access_block.lake.ignore_public_acls && aws_s3_bucket_public_access_block.lake.restrict_public_buckets
    error_message = "Check all five prefixes and the four public access settings."
  }
  assert {
    condition     = aws_s3_bucket_versioning.lake.versioning_configuration[0].status == "Enabled" && one(aws_s3_bucket_server_side_encryption_configuration.lake.rule).apply_server_side_encryption_by_default[0].sse_algorithm == "AES256"
    error_message = "Enable versioning and SSE-S3."
  }
  assert {
    condition     = length(aws_budgets_budget.monthly.notification) == 2
    error_message = "Both actual and forecast notifications are required."
  }
}

run "reject_cross_account_operator" {
  command = plan
  variables {
    operator_arn = "arn:aws:iam::123456789013:role/demo"
  }
  expect_failures = [aws_iam_role.writer]
}

run "github_only" {
  command = plan
  variables {
    operator_arn           = ""
    create_github_provider = true
    github_subject         = "repo:AdityaBharde@123/ReconIQ@456:ref:refs/heads/main"
  }
  assert {
    condition     = length(aws_iam_openid_connect_provider.github) == 1
    error_message = "GitHub provider must be created on request."
  }
}
run "reject_wrong_branch" {
  command = plan
  variables {
    github_subject = "repo:AdityaBharde/ReconIQ:ref:refs/heads/other"
  }
  expect_failures = [var.github_subject]
}
