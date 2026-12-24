# Optional ECR infrastructure

The registry stack is optional and requires explicit approval for AWS spending before applying.
Nothing here provisions an always-running compute service. The existing portfolio pipeline
publishes to Azure and uses the separate private S3 lake.

## State and locking

Give the provisioning identity permissions for S3, ECR and the specific publisher role.
Keep the registry publisher separate from the Terraform identity. For the managed backend,
allow the Terraform identity to list the environment prefix and to get and put its state
object. Allow get, put and delete on its sibling .tflock object. The publisher should
have no access to the state bucket. [S3 backend permissions](https://developer.hashicorp.com/terraform/language/backend/s3#s3-bucket-permissions)

From infrastructure/cloud/state, use a current Terraform 1.10+ CLI and an AWS session for
the intended account. Review the saved plan before applying. Bootstrap state is local and
must be backed up privately. The state bucket has versioning, encryption, public access
blocking, and a policy requiring HTTPS.

```bash
terraform init
terraform plan -out=state.tfplan -var 'account_id=REPLACE_ACCOUNT'
terraform apply state.tfplan
```

Copy the appropriate environment file under environments to a local file and fill in the
state bucket name. Development and production must use separate state keys. Use separate
AWS accounts for stronger isolation when available. Use one working directory per environment
and confirm the target AWS account and region before initializing. Keep tfvars, plan files
and Terraform state private. See [S3 lockfile configuration](https://developer.hashicorp.com/terraform/language/backend/s3).

From infrastructure/cloud/registry, initialize with the appropriate backend file and review
the registry plan before applying. Replace the sample subject with the exact repository
subject for the named GitHub environment. Repositories with immutable claims include owner
and repository IDs. Create the GitHub environment first and restrict deployments from it to
main. Configure required reviewers for production if supported by your GitHub plan.

```bash
terraform init -reconfigure -backend-config=../environments/dev.local.s3.tfbackend
terraform plan -out=registry.tfplan \
  -var 'account_id=REPLACE_ACCOUNT' \
  -var 'environment=dev' \
  -var 'github_subject=repo:AdityaBharde@OWNER_ID/ReconIQ@REPO_ID:environment:ecr-dev'
terraform apply registry.tfplan
terraform output
```

## Publish and restore an image

In the corresponding GitHub environment, set ECR_ROLE_ARN to the publisher_role output and
set ECR_REGION to the region. Dispatch **Publish Bronze image to ECR** on main. AWS grants
temporary access only to the selected environment's repository. ECR scans new pushes and
the job prints the immutable tagged release and digest. The repository retains tagged
releases for rollback. Review their storage usage periodically.

To restore an earlier release, run the same workflow with its existing digest in
restore_digest. The workflow publishes a new immutable tag for that image. Update the
image digest in your chosen deployment separately. [ECR image retagging](https://docs.aws.amazon.com/AmazonECR/latest/userguide/image-retag.html)

## Retire a registry

List the images and verify backups before deleting tags or manifests. The repository rejects
destruction while it contains images. After the repository is empty, verify the state key
and review the destroy plan before applying. Leave the state bucket in place until all
environments are retired and state and lock objects have been backed up. Its destroy protection
guards against accidental deletion.

```bash
terraform plan -destroy -out=registry-destroy.tfplan -var-file=approved-environment.tfvars
terraform apply registry-destroy.tfplan
```
