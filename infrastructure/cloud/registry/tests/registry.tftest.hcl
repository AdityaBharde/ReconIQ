mock_provider "aws" {}

variables {
  account_id     = "123456789012"
  environment    = "dev"
  github_subject = "repo:AdityaBharde@123/ReconIQ@456:environment:ecr-dev"
}

run "plan_development_role" {
  command = plan

  assert {
    condition     = aws_iam_role.publisher.name == "reconiq-ecr-dev"
    error_message = "Development role must have an isolated name."
  }
}

run "reject_mismatched_subject" {
  command = plan

  variables {
    environment = "prod"
  }

  expect_failures = [aws_iam_role.publisher]
}
