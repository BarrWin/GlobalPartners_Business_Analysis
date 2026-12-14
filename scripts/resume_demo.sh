#!/usr/bin/env bash
# Resumes a paused demo (run in AWS CloudShell): starts RDS, then turns the daily Glue schedule back on.
set -euo pipefail
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
aws rds start-db-instance --db-instance-identifier globalpartners-source >/dev/null || true
aws rds wait db-instance-available --db-instance-identifier globalpartners-source
aws glue start-trigger --name globalpartners-1-schedule >/dev/null
echo "Resumed: RDS available, daily workflow scheduled again at 10:30 AM ET (15:30 UTC)."
