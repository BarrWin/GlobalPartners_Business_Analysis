#!/usr/bin/env bash
# Resumes a paused demo (run in AWS CloudShell): starts RDS, then turns the daily Glue schedule back on.
set -euo pipefail
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
aws rds start-db-instance --db-instance-identifier globalpartners-onprem-sql >/dev/null || true
aws rds wait db-instance-available --db-instance-identifier globalpartners-onprem-sql
VM=$(aws ec2 describe-instances --filters Name=tag:Name,Values=globalpartners-powerbi-gateway \
  Name=instance-state-name,Values=stopped --query 'Reservations[].Instances[].InstanceId' --output text)
[ -n "$VM" ] && aws ec2 start-instances --instance-ids $VM >/dev/null && echo "Started Power BI instance $VM"
aws glue start-trigger --name globalpartners-1-schedule >/dev/null
echo "Resumed: RDS available, daily workflow scheduled again at 10:30 AM ET (15:30 UTC)."
