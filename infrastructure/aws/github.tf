variable "create_github_provider" {
  type    = bool
  default = false
}

resource "aws_iam_openid_connect_provider" "github" {
  count          = var.create_github_provider ? 1 : 0
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

locals {
  provider_arn = var.create_github_provider ? aws_iam_openid_connect_provider.github[0].arn : "arn:aws:iam::${var.account_id}:oidc-provider/token.actions.githubusercontent.com"
  github_trust = {
    Effect    = "Allow"
    Principal = { Federated = local.provider_arn }
    Action    = "sts:AssumeRoleWithWebIdentity"
    Condition = {
      StringEquals = {
        "token.actions.githubusercontent.com:aud" = "sts.amazonaws.com"
        "token.actions.githubusercontent.com:sub" = var.github_subject
      }
    }
  }
}

variable "github_subject" {
  type    = string
  default = "repo:AdityaBharde/ReconIQ:ref:refs/heads/main"
  validation {
    condition     = can(regex("^repo:AdityaBharde(@[0-9]+)?/ReconIQ(@[0-9]+)?:ref:refs/heads/main$", var.github_subject))
    error_message = "Only the ReconIQ main branch may assume this role."
  }
}
