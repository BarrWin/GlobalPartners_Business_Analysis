#!/usr/bin/env bash
# =====================================================================
# GlobalPartners - one-command demo deployment. Run in AWS CloudShell:
#
#   git clone https://github.com/BarrWin/GlobalPartners_Business_Analysis.git
#   cd GlobalPartners_Business_Analysis && bash scripts/deploy_demo.sh
#
# Uses the default VPC; creates the VPN with example on-prem settings (it never connects)
# and no Power BI gateway. Source data is loaded by the seed job instead of replication.
# Steps: artifacts bucket -> upload code + seed data -> CloudFormation stack
#        -> seed RDS -> run the Glue workflow -> CLV backfill -> Athena views.
# Safe to re-run. Remove everything with: bash scripts/teardown_demo.sh
# =====================================================================
set -euo pipefail
REGION="${AWS_REGION:-us-east-1}"
STACK="globalpartners"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
ART="globalpartners-artifacts-${ACCOUNT}"
export AWS_DEFAULT_REGION="$REGION"
log() { printf '\n==> %s\n' "$*"; }

log "Account ${ACCOUNT}, region ${REGION}"

log "1/7 Artifacts bucket s3://${ART}"
aws s3api head-bucket --bucket "$ART" 2>/dev/null || {
  if [ "$REGION" = "us-east-1" ]; then aws s3api create-bucket --bucket "$ART"
  else aws s3api create-bucket --bucket "$ART" --create-bucket-configuration LocationConstraint="$REGION"; fi
  aws s3api put-public-access-block --bucket "$ART" --public-access-block-configuration \
    BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
  aws s3api put-bucket-encryption --bucket "$ART" --server-side-encryption-configuration \
    '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
}

log "2/7 Upload Glue code and seed data"
rm -f /tmp/common.zip && (cd src && zip -qr /tmp/common.zip common -x "*/__pycache__/*")
aws s3 cp /tmp/common.zip "s3://${ART}/glue/common.zip"
aws s3 sync src/glue_jobs "s3://${ART}/glue/jobs/" --exclude "__pycache__/*" --delete
aws s3 sync data/seed "s3://${ART}/seed/"

log "3/7 Network: default VPC"
VPC=$(aws ec2 describe-vpcs --filters Name=isDefault,Values=true --query 'Vpcs[0].VpcId' --output text)
[ "$VPC" != "None" ] || { echo "No default VPC in ${REGION}. Create one: aws ec2 create-default-vpc"; exit 1; }
read -r SUB1 AZ1 < <(aws ec2 describe-subnets --filters Name=vpc-id,Values="$VPC" Name=availability-zone,Values="${REGION}a" \
  --query 'Subnets[0].[SubnetId,AvailabilityZone]' --output text)
SUB2=$(aws ec2 describe-subnets --filters Name=vpc-id,Values="$VPC" Name=availability-zone,Values="${REGION}b" \
  --query 'Subnets[0].SubnetId' --output text)
RTB=$(aws ec2 describe-route-tables --filters Name=vpc-id,Values="$VPC" Name=association.main,Values=true \
  --query 'RouteTables[0].RouteTableId' --output text)
echo "VPC=${VPC} subnets=${SUB1},${SUB2} az=${AZ1} route-table=${RTB}"

log "4/7 CloudFormation stack '${STACK}' (RDS takes ~15 minutes on first deploy)"
aws cloudformation deploy --stack-name "$STACK" --template-file infra/globalpartners-stack.yaml \
  --capabilities CAPABILITY_NAMED_IAM --no-fail-on-empty-changeset \
  --parameter-overrides ArtifactsBucketName="$ART" VpcId="$VPC" PrivateSubnetIds="${SUB1},${SUB2}" \
    GlueSubnetId="$SUB1" GlueSubnetAz="$AZ1" PrivateRouteTableIds="$RTB" \
    CreateVpn=true OnPremPublicIp=203.0.113.10 OnPremCidr=10.10.0.0/16 CreatePowerBiGateway=false
out() { aws cloudformation describe-stacks --stack-name "$STACK" --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text; }
WORKFLOW=$(out WorkflowName); SEED_JOB=$(out SeedJobName); CLV_JOB=$(out ClvJobName); WG=$(out AthenaWorkgroup)

wait_job() {   # job-name run-id
  local state
  while true; do
    state=$(aws glue get-job-run --job-name "$1" --run-id "$2" --query 'JobRun.JobRunState' --output text)
    case "$state" in
      SUCCEEDED) echo "  $1: SUCCEEDED"; return 0 ;;
      FAILED|ERROR|TIMEOUT|STOPPED)
        echo "  $1: $state"; aws glue get-job-run --job-name "$1" --run-id "$2" --query 'JobRun.ErrorMessage' --output text; return 1 ;;
      *) sleep 30 ;;
    esac
  done
}

log "5/7 Seed RDS with the source data (stands in for on-prem replication)"
if [ "${SKIP_SEED:-0}" != "1" ]; then
  RUN=$(aws glue start-job-run --job-name "$SEED_JOB" --query JobRunId --output text)
  wait_job "$SEED_JOB" "$RUN"
fi

log "6/7 Run the daily Glue workflow, then the one-time CLV backfill"
WRUN=$(aws glue start-workflow-run --name "$WORKFLOW" --query RunId --output text)
while true; do
  read -r WSTATE DONE FAILED TOTAL < <(aws glue get-workflow-run --name "$WORKFLOW" --run-id "$WRUN" \
    --query 'Run.[Status,Statistics.SucceededActions,Statistics.FailedActions,Statistics.TotalActions]' --output text)
  echo "  workflow ${WSTATE}: ${DONE}/${TOTAL} jobs succeeded, ${FAILED} failed"
  [ "$FAILED" != "0" ] && { echo "A job failed - see Glue console > Workflows > ${WORKFLOW}"; exit 1; }
  [ "$WSTATE" = "COMPLETED" ] && break
  sleep 45
done
RUN=$(aws glue start-job-run --job-name "$CLV_JOB" --arguments '{"--mode":"backfill"}' --query JobRunId --output text)
wait_job "$CLV_JOB" "$RUN"

log "7/7 Athena views and row counts"
athena() {
  local id state
  id=$(aws athena start-query-execution --work-group "$WG" --query-string "$1" --query QueryExecutionId --output text)
  while true; do
    state=$(aws athena get-query-execution --query-execution-id "$id" --query 'QueryExecution.Status.State' --output text)
    case "$state" in SUCCEEDED) break ;; FAILED|CANCELLED)
      aws athena get-query-execution --query-execution-id "$id" --query 'QueryExecution.Status.StateChangeReason' --output text; return 1 ;; esac
    sleep 2
  done
  echo "$id"
}
# run each CREATE VIEW statement from the Power BI views file
python3 - <<'PY' > /tmp/views.txt
import re
sql = open("dashboard/powerbi/athena_views.sql").read()
sql = "\n".join(l for l in sql.splitlines() if not l.strip().startswith("--"))
for stmt in [s.strip() for s in sql.split(";") if s.strip()]:
    print(re.sub(r"\s+", " ", stmt) + "\x1e")
PY
while IFS= read -r -d $'\x1e' stmt; do
  stmt="$(echo "$stmt" | sed 's/^[[:space:]]*//')"; [ -n "$stmt" ] && athena "$stmt" >/dev/null
done < /tmp/views.txt
QID=$(athena "SELECT 'fact_order' t, count(*) n FROM gp_gold.fact_order UNION ALL
  SELECT 'fact_order_line', count(*) FROM gp_gold.fact_order_line UNION ALL
  SELECT 'dim_customer', count(*) FROM gp_gold.dim_customer UNION ALL
  SELECT 'fact_customer_daily_clv', count(*) FROM gp_gold.fact_customer_daily_clv UNION ALL
  SELECT 'v_customer_clv_latest', count(*) FROM gp_gold.v_customer_clv_latest")
aws athena get-query-results --query-execution-id "$QID" --query 'ResultSet.Rows[].Data[].VarCharValue' --output text | xargs -n2 printf '  %-26s %s\n'

log "Done. Workflow '${WORKFLOW}' now runs daily at 10:30 AM ET (15:30 UTC). Athena workgroup: ${WG}"
