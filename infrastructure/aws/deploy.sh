#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
umask 077
export AWS_REGION=ap-south-1
export AWS_DEFAULT_REGION="$AWS_REGION"
export AWS_PAGER=""
id=$(aws sts get-caller-identity --query Account --output text)
echo "AWS account $id, region $AWS_REGION"
if [[ ! -e terraform.tfvars.json ]]; then
  if [[ -f terraform.tfstate ]]; then echo "Restore the original tfvars for this state first"; exit 1; fi
  arn="arn:aws:iam::$id:oidc-provider/token.actions.githubusercontent.com"
  providers=$(aws iam list-open-id-connect-providers --query 'OpenIDConnectProviderList[].Arn' --output text)
  create=true
  if grep -Fqw "$arn" <<<"$providers"; then
    create=false
    clients=$(aws iam get-open-id-connect-provider --open-id-connect-provider-arn "$arn" --query ClientIDList --output text)
    grep -Fqw sts.amazonaws.com <<<"$clients" || { echo "Add sts.amazonaws.com to the existing GitHub provider first"; exit 1; }
  fi
  read -rp 'AWS budget notification email: ' email
  jq -n --arg account_id "$id" --arg alert_email "$email" --argjson create_github_provider "$create" \
    '{account_id:$account_id, alert_email:$alert_email, create_github_provider:$create_github_provider}' > terraform.tfvars.json
fi
export TF_DATA_DIR="/tmp/reconiq-$USER/terraform"
mkdir -p "$TF_DATA_DIR"
version=1.10.5
file="terraform_${version}_linux_amd64.zip"
base="https://releases.hashicorp.com/terraform/$version"
(
  cd "$TF_DATA_DIR"
  curl -fsSLO "$base/$file"
  curl -fsSL "$base/terraform_${version}_SHA256SUMS" | grep "  $file$" | sha256sum -c -
  unzip -oq "$file" terraform
)
tf="$TF_DATA_DIR/terraform"
"$tf" init -lockfile=readonly
"$tf" validate
"$tf" apply
echo "Set the GitHub Actions repository variable BRONZE_ROLE_ARN to the writer_role output."
