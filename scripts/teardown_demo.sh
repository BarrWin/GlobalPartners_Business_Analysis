#!/usr/bin/env bash
# Deletes the demo deployment (run in AWS CloudShell). The source SQL Server keeps a final snapshot.
set -euo pipefail
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
for b in raw bronze lake athena-results; do aws s3 rm "s3://globalpartners-${b}-${ACCOUNT}" --recursive || true; done
aws cloudformation delete-stack --stack-name globalpartners
aws cloudformation wait stack-delete-complete --stack-name globalpartners
aws s3 rb "s3://globalpartners-artifacts-${ACCOUNT}" --force || true
echo "Deleted. Glue databases gp_silver/gp_gold were removed with the stack."
