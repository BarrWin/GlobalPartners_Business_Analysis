"""
Runs SQL Server scripts against the on-prem source database from the on-prem VPN host
(the strongSwan EC2 instance, which sits in the same VPC as the source).

- Splits each file into batches on lines that hold only GO (as sqlcmd does).
- Replaces $(Name) variables given with --var Name=value (as sqlcmd -v does).
- Reads the login from AWS Secrets Manager; the password never appears on screen.

Usage (scripts/load_source.sh runs this through AWS Systems Manager):
  python3 source_sql.py --region us-east-1 --secret <secret-arn> --host <rds-endpoint> \
      --var SourceBucket=<bucket> 01_create_database_and_tables.sql 02_load_source_csvs.sql
"""
import argparse
import json
import re

import boto3
import pytds

GO = re.compile(r"^\s*GO\s*$", re.IGNORECASE | re.MULTILINE)


def batches(path, variables):
    with open(path, encoding="utf-8") as f:
        text = f.read()
    for name, value in variables.items():
        text = text.replace(f"$({name})", value)
    return [b.strip() for b in GO.split(text) if b.strip()]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--region", required=True)
    ap.add_argument("--secret", required=True)
    ap.add_argument("--host", required=True)
    ap.add_argument("--var", action="append", default=[])
    ap.add_argument("files", nargs="+")
    a = ap.parse_args()

    secret = json.loads(
        boto3.client("secretsmanager", region_name=a.region).get_secret_value(SecretId=a.secret)["SecretString"])
    variables = dict(v.split("=", 1) for v in a.var)

    with pytds.connect(server=a.host, port=1433, database="master", user=secret["username"],
                       password=secret["password"], autocommit=True, timeout=1800, login_timeout=30) as conn:
        for path in a.files:
            print(f"== {path}")
            for batch in batches(path, variables):
                with conn.cursor() as cur:
                    cur.execute(batch)
                    while True:          # print every result set the batch returns
                        if cur.description:
                            cols = [c[0] for c in cur.description]
                            for row in cur.fetchall():
                                print("   " + ", ".join(f"{c}={v}" for c, v in zip(cols, row)))
                        if not cur.nextset():
                            break
    print("done")


if __name__ == "__main__":
    main()
