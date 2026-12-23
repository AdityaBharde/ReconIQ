# Step 3 · Private S3 Bronze storage

## Deploy in the AWS web console

1. In GitHub Actions open **Verified portfolio** on main. Download the **lake-setup** artifact from a successful push or manual run. This zip contains Terraform, the provider lock, a shell script and the exact main-branch OIDC subject. It contains no AWS keys. Use a trusted commit.
2. Sign in to the intended AWS account with a non-root identity that can provision S3, IAM roles and budgets. Select Mumbai and open CloudShell. Under Actions → Upload file upload lake-setup.zip.
3. Run the following in a standard x86_64 CloudShell session. Use the same directory and region for later changes. Inspect the plan and enter yes only if the account, permissions and budget are correct.

```bash
mkdir -p ~/reconiq-lake
unzip -o ~/lake-setup.zip -d ~/reconiq-lake
cd ~/reconiq-lake
bash deploy.sh
```

Supply the notification email locally. The script checks for an existing GitHub OIDC provider and adds one only if missing. The default budget covers the entire account ($5/month, actual 80%, forecast 100%). It will not cap charges. Current S3 data accumulates and incurs storage and request charges. Terraform leaves the bucket nonempty on destroy. Keep a private backup of terraform.tfstate and terraform.tfvars.json. Never upload these to GitHub or replace a previous state with a fresh deployment.

4. In GitHub Settings → Secrets and variables → Actions → Variables add **BRONZE_ROLE_ARN** with the Terraform **writer_role** output. Leave the Azure settings unchanged. The role trusts the configured main branch subject with audience sts.amazonaws.com. Protect main and review workflow changes because jobs on that branch with id-token access can request this role.
5. Run **Verified portfolio** on main. Look for equal kafka and delta counts and zero missing and extra rows in the batch logs. In the bucket check bronze/portfolio-RUNID-ATTEMPT/_delta_log/, ingestion_date partitions and checkpoints/portfolio-RUNID-ATTEMPT/commits/. No S3 URLs or credentials are published in the HTML.
6. Run **Seed S3 recovery test** once on main. It creates 100,000 test records with duplicates, nulls and malformed bytes, kills Spark after the first commit and saves only a stopped synthetic Kafka volume as an artifact. **Verify S3 recovery** runs automatically on another runner. It restores the same broker offsets and resumes from the same private checkpoint. Check the resumed batch ID is positive and the final audit is 100000 / 100000 with zero differences. Run a new seed if the temporary one-hour Kafka retention window expires. Test data remains in bronze/bronze-test-* and checkpoints/bronze-test-*.

Each scheduled portfolio job has a new broker with offsets starting at zero. It must never reuse a previous run's checkpoint. Spark uses a separate Delta table and checkpoint per attempt, and restarts against the same checkpoint within that attempt. The controlled recovery test preserves the broker across workflows to verify genuine continuity. Removing BRONZE_ROLE_ARN returns subsequent reports to disposable local storage. A configured but invalid role fails the job before publishing.

For offline infrastructure checks use terraform init, terraform validate and terraform test in this directory. For a local recovery rehearsal run python -m tests.lake_recovery seed then python -m tests.lake_recovery recover from the repository root with Docker running.
