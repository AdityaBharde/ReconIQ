terraform {
  required_providers {
    aws = { source = "hashicorp/aws" }
  }
}

variable "name" { type = string }
variable "retain_images" {
  type    = number
  default = 20
  validation {
    condition     = var.retain_images >= 5 && floor(var.retain_images) == var.retain_images
    error_message = "Retain at least five images. Enter a whole number."
  }
}

resource "aws_ecr_repository" "this" {
  name                 = var.name
  image_tag_mutability = "IMMUTABLE"
  force_delete         = false

  image_scanning_configuration { scan_on_push = true }
  encryption_configuration { encryption_type = "AES256" }
}

resource "aws_ecr_lifecycle_policy" "this" {
  repository = aws_ecr_repository.this.name
  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Remove unused image manifests"
      selection    = { tagStatus = "untagged", countType = "imageCountMoreThan", countNumber = var.retain_images }
      action       = { type = "expire" }
    }]
  })
}

output "arn" { value = aws_ecr_repository.this.arn }
output "url" { value = aws_ecr_repository.this.repository_url }
