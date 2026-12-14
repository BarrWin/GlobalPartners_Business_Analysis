#!/usr/bin/env bash
# Adds the Windows Power BI instance to an existing demo stack (run in AWS CloudShell).
# It installs Power BI Desktop, the Athena ODBC 2.x driver and a "GlobalPartnersAthena" DSN on first boot (~15 min).
set -euo pipefail
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
ART="globalpartners-artifacts-${ACCOUNT}"
aws cloudformation deploy --stack-name globalpartners --template-file infra/globalpartners-stack.yaml \
  --capabilities CAPABILITY_NAMED_IAM --no-fail-on-empty-changeset \
  --parameter-overrides ArtifactsBucketName="$ART" CreatePowerBiGateway=true
out() { aws cloudformation describe-stacks --stack-name globalpartners --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text; }
cat <<MSG

Power BI instance: $(out PowerBiInstanceId)
Password secret:   $(out PowerBiAdminSecret)  (Secrets Manager > Retrieve secret value)

1. Wait ~15 minutes for setup (log on the instance: C:\\gp-setup.log).
2. Systems Manager > Fleet Manager > select the instance > Node actions > Connect > Connect with Remote Desktop.
3. User name: Administrator, password from the secret above.
4. Open Power BI Desktop > Get data > Amazon Athena > DSN: GlobalPartnersAthena > Import.
   Guide: C:\\Users\\Public\\Desktop\\GlobalPartners\\...\\dashboard\\powerbi\\POWER_BI_BUILD_GUIDE.md
MSG
