#!/usr/bin/env bash
# Runs (or re-runs) infra/powerbi_setup.ps1 on the Power BI Windows instance through SSM and prints a summary.
set -euo pipefail
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
VM=$(aws ec2 describe-instances --filters Name=tag:Name,Values=globalpartners-powerbi-gateway \
  Name=instance-state-name,Values=running --query 'Reservations[].Instances[].InstanceId' --output text)
URL="https://raw.githubusercontent.com/BarrWin/globalpartners_business_analysis/main/infra/powerbi_setup.ps1"
CMD=$(aws ssm send-command --instance-ids "$VM" --document-name AWS-RunPowerShellScript --timeout-seconds 3600 \
  --parameters "{\"executionTimeout\":[\"3600\"],\"commands\":[\"Invoke-WebRequest '$URL' -OutFile C:\\\\gp-setup.ps1 -UseBasicParsing\",\"powershell -ExecutionPolicy Bypass -File C:\\\\gp-setup.ps1\"]}" \
  --query Command.CommandId --output text)
echo "Setup running on $VM (command $CMD); Power BI Desktop download + install takes ~10 minutes."
while true; do
  STATUS=$(aws ssm get-command-invocation --command-id "$CMD" --instance-id "$VM" --query Status --output text 2>/dev/null || echo Pending)
  case "$STATUS" in Success|Failed|Cancelled|TimedOut) break ;; esac
  sleep 30
done
echo "Status: $STATUS"
aws ssm get-command-invocation --command-id "$CMD" --instance-id "$VM" --query StandardOutputContent --output text | grep -E "SUMMARY|MSI" || true
