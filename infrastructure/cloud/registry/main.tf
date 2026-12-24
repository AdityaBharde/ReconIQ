terraform {
  required_version = "~> 1.10"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.100.0"
    }
  }
  backend "s3" {}
}

variable "account_id" {
  type = string
  validation {
    condition     = can(regex("^[0-9]{12}$", var.account_id))
    error_message = "Enter the exact target AWS account ID."
  }
}
variable "region" {
  type    = string
  default = "ap-south-1"
}
variable "environment" {
  type = string
  validation {
    condition     = contains(["dev", "prod"], var.environment)
    error_message = "Choose dev or prod."
  }
}
variable "github_subject" {
  type = string
  validation {
    condition     = can(regex("^repo:AdityaBharde(@[0-9]+)?/ReconIQ(@[0-9]+)?:environment:ecr-(dev|prod)$", var.github_subject))
    error_message = "Supply the repository's exact OIDC subject for ecr-dev or ecr-prod."
  }
}

provider "aws" {
  region              = var.region
  allowed_account_ids = [var.account_id]
  default_tags {
    tags = { Project = "ReconIQ", Environment = var.environment, ManagedBy = "Terraform" }
  }
}

module "registry" {
  source = "../modules/ecr"
  name   = "reconiq-${var.environment}/bronze"
}

resource "aws_iam_role" "publisher" {
  name = "reconiq-ecr-${var.environment}"
  lifecycle {
    precondition {
      condition     = endswith(var.github_subject, ":environment:ecr-${var.environment}")
      error_message = "The OIDC subject must match the target environment."
    }
  }
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect = "Allow"
      Principal = {
        Federated = "arn:aws:iam::${var.account_id}:oidc-provider/token.actions.githubusercontent.com"
      }
      Action = "sts:AssumeRoleWithWebIdentity"
      Condition = { StringEquals = {
        "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
        "token.actions.githubusercontent.com:sub" = var.github_subject
      } }
    }]
  })
}

resource "aws_iam_role_policy" "publisher" {
  name = "publish-bronze"
  role = aws_iam_role.publisher.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = "ecr:GetAuthorizationToken", Resource = "*" },
      {
        Effect   = "Allow"
        Resource = module.registry.arn
        Action = ["ecr:BatchCheckLayerAvailability", "ecr:BatchGetImage", "ecr:CompleteLayerUpload",
          "ecr:DescribeImages", "ecr:DescribeImageScanFindings", "ecr:GetDownloadUrlForLayer",
        "ecr:InitiateLayerUpload", "ecr:PutImage", "ecr:UploadLayerPart"]
      }
    ]
  })
}

output "repository" { value = module.registry.url }
output "publisher_role" { value = aws_iam_role.publisher.arn }
