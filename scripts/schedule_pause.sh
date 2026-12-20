#!/usr/bin/env bash
# Schedules a one-time pause of the demo (run in AWS CloudShell):
#   stops the RDS instance, the Power BI Windows instance (if any) and the daily Glue
#   schedule at the given Eastern time.
#   bash scripts/schedule_pause.sh 2026-12-16T23:30:00
# The VPN connection and VPC endpoints keep billing; teardown_demo.sh removes them.
# AWS restarts a stopped RDS instance after 7 days; run resume_demo.sh or teardown_demo.sh before then.
set -euo pipefail
WHEN="${1:?usage: schedule_pause.sh YYYY-MM-DDTHH:MM:SS (America/New_York)}"
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
ROLE=globalpartners-pause-scheduler

if ! aws iam get-role --role-name "$ROLE" >/dev/null 2>&1; then
  aws iam create-role --role-name "$ROLE" --assume-role-policy-document '{
    "Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"scheduler.amazonaws.com"},
    "Action":"sts:AssumeRole","Condition":{"StringEquals":{"aws:SourceAccount":"'"$ACCOUNT"'"}}}]}' >/dev/null
  sleep 10   # let IAM propagate
fi
aws iam put-role-policy --role-name "$ROLE" --policy-name pause-demo --policy-document '{
  "Version":"2012-10-17","Statement":[
    {"Effect":"Allow","Action":"rds:StopDBInstance","Resource":"arn:aws:rds:'"$AWS_DEFAULT_REGION:$ACCOUNT"':db:globalpartners-onprem-sql"},
    {"Effect":"Allow","Action":"glue:StopTrigger","Resource":"arn:aws:glue:'"$AWS_DEFAULT_REGION:$ACCOUNT"':trigger/globalpartners-1-schedule"}]}'

aws iam put-role-policy --role-name "$ROLE" --policy-name pause-powerbi-vm --policy-document '{
  "Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"ec2:StopInstances",
  "Resource":"arn:aws:ec2:'"$AWS_DEFAULT_REGION:$ACCOUNT"':instance/*",
  "Condition":{"StringEquals":{"aws:ResourceTag/Name":"globalpartners-powerbi-gateway"}}}]}'
VM=$(aws ec2 describe-instances --filters Name=tag:Name,Values=globalpartners-powerbi-gateway \
  Name=instance-state-name,Values=pending,running --query 'Reservations[].Instances[].InstanceId' --output text)
ROLE_ARN="arn:aws:iam::${ACCOUNT}:role/${ROLE}"

schedule() {  # name target-arn input-json
  aws scheduler delete-schedule --name "$1" >/dev/null 2>&1 || true
  aws scheduler create-schedule --name "$1" \
    --schedule-expression "at(${WHEN})" --schedule-expression-timezone America/New_York \
    --flexible-time-window Mode=OFF --action-after-completion DELETE \
    --target "{\"Arn\":\"$2\",\"RoleArn\":\"${ROLE_ARN}\",\"Input\":$(printf '%s' "$3" | python3 -c 'import json,sys;print(json.dumps(sys.stdin.read()))')}" >/dev/null
  echo "scheduled $1 at ${WHEN} America/New_York"
}
schedule globalpartners-pause-glue arn:aws:scheduler:::aws-sdk:glue:stopTrigger '{"Name":"globalpartners-1-schedule"}'
schedule globalpartners-pause-rds  arn:aws:scheduler:::aws-sdk:rds:stopDBInstance '{"DbInstanceIdentifier":"globalpartners-onprem-sql"}'
[ -n "$VM" ] && schedule globalpartners-pause-powerbi-vm arn:aws:scheduler:::aws-sdk:ec2:stopInstances "{\"InstanceIds\":[\"$VM\"]}"
aws scheduler list-schedules --name-prefix globalpartners-pause --query 'Schedules[].[Name,State]' --output text
