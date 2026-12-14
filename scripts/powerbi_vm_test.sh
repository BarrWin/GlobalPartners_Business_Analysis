#!/usr/bin/env bash
# Checks from the Power BI instance that the GlobalPartnersAthena DSN can query the Gold layer.
set -euo pipefail
export AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}"
VM=$(aws ec2 describe-instances --filters Name=tag:Name,Values=globalpartners-powerbi-gateway \
  Name=instance-state-name,Values=running --query 'Reservations[].Instances[].InstanceId' --output text)
PS='$c = New-Object System.Data.Odbc.OdbcConnection "DSN=GlobalPartnersAthena"; $c.Open(); $q = $c.CreateCommand(); $q.CommandTimeout = 120; $q.CommandText = "SELECT count(*) FROM gp_gold.v_customer_clv_latest"; Write-Output ("customers_via_dsn=" + $q.ExecuteScalar()); $c.Close()'
CMD=$(aws ssm send-command --instance-ids "$VM" --document-name AWS-RunPowerShellScript \
  --parameters "$(python3 -c 'import json,sys;print(json.dumps({"commands":[sys.argv[1]]}))' "$PS")" \
  --query Command.CommandId --output text)
sleep 25
aws ssm get-command-invocation --command-id "$CMD" --instance-id "$VM" \
  --query '[Status,StandardOutputContent,StandardErrorContent]' --output text
