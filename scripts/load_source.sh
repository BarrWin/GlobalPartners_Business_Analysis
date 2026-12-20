#!/usr/bin/env bash
# Loads the three source files into the on-prem SQL Server (run in AWS CloudShell after the stack is up).
#   1. Uploads the CSVs to s3://<artifacts>/source/ and the SQL scripts to s3://<artifacts>/sql/
#   2. On the on-prem VPN host (strongSwan EC2, through Systems Manager) runs
#      sql/sqlserver/01 and 02: 02 pulls the files with the RDS S3 integration and BULK INSERTs them.
set -euo pipefail
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
STACK="${STACK:-globalpartners}"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
ART="globalpartners-artifacts-${ACCOUNT}"
out() { aws cloudformation describe-stacks --stack-name "$STACK" --query "Stacks[0].Outputs[?OutputKey=='$1'].OutputValue" --output text; }
HOST=$(out SourceDbEndpoint); SECRET=$(out SourceDbSecretArn); VPNHOST=$(out OnPremVpnHostId)

echo "==> upload source files and SQL scripts"
TMP=$(mktemp -d)
for f in order_items order_item_options date_dim; do gunzip -c "data/seed/${f}.csv.gz" > "${TMP}/${f}.csv"; done
aws s3 sync "$TMP" "s3://${ART}/source/" --exclude "*" --include "*.csv"
aws s3 cp sql/sqlserver/01_create_database_and_tables.sql "s3://${ART}/sql/"
aws s3 cp sql/sqlserver/02_load_source_csvs.sql "s3://${ART}/sql/"
aws s3 cp scripts/source_sql.py "s3://${ART}/sql/"
rm -rf "$TMP"

echo "==> wait for the on-prem VPN host to report to Systems Manager"
for _ in $(seq 1 40); do
  [ "$(aws ssm describe-instance-information --filters Key=InstanceIds,Values="$VPNHOST" \
        --query 'InstanceInformationList[0].PingStatus' --output text)" = "Online" ] && break
  sleep 15
done

echo "==> run 01 and 02 on ${HOST} from ${VPNHOST}"
CMD=$(python3 - "$ART" "$AWS_DEFAULT_REGION" "$SECRET" "$HOST" <<'PY'
import json, sys
art, region, secret, host = sys.argv[1:]
lines = [
    "set -e", "mkdir -p /opt/gp && cd /opt/gp",
    "for f in source_sql.py 01_create_database_and_tables.sql 02_load_source_csvs.sql; do "
    f"python3 -c \"import boto3,sys;boto3.client('s3').download_file('{art}','sql/'+sys.argv[1],sys.argv[1])\" $f; done",
    f"python3 source_sql.py --region {region} --secret {secret} --host {host} --var SourceBucket={art} "
    "01_create_database_and_tables.sql 02_load_source_csvs.sql",
]
print(json.dumps({"commands": lines, "executionTimeout": ["3600"]}))
PY
)
CID=$(aws ssm send-command --instance-ids "$VPNHOST" --document-name AWS-RunShellScript \
  --parameters "$CMD" --timeout-seconds 600 --query Command.CommandId --output text)
while true; do
  STATUS=$(aws ssm get-command-invocation --command-id "$CID" --instance-id "$VPNHOST" --query Status --output text 2>/dev/null || echo Pending)
  case "$STATUS" in Pending|InProgress|Delayed) sleep 15 ;; *) break ;; esac
done
aws ssm get-command-invocation --command-id "$CID" --instance-id "$VPNHOST" \
  --query '[StandardOutputContent,StandardErrorContent]' --output text
[ "$STATUS" = "Success" ] || { echo "Source load failed ($STATUS)"; exit 1; }
echo "Source loaded."
