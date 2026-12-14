#!/usr/bin/env bash
# One-time Git setup for this project. Run from the project folder:
#   bash scripts/init_repo.sh https://github.com/<you>/GlobalPartners_Business_Analysis.git
set -euo pipefail
REMOTE="${1:-}"

git init -b main
git config user.name  "BarrWin"
git config user.email "Bkeymist@gmail.com"


git add .
git commit -m "GlobalPartners Business Analysis: pipeline, docs and CI/CD"

if [ -n "$REMOTE" ]; then
  git remote add origin "$REMOTE"
  git push -u origin main
fi
git log --format='%an <%ae> | %s' -1
