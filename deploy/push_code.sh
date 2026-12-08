#!/bin/bash
# Run in CloudShell after changing the code: uploads it to S3.
# Then on the master run:  sudo bash /opt/sparkapp/code/deploy/update_app.sh
set -euo pipefail
export AWS_DEFAULT_REGION="${REGION:-$(aws configure get region || echo eu-north-1)}"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
BUCKET="${BUCKET:-spark-data-${ACCOUNT}-${AWS_DEFAULT_REGION}}"
HERE="$(cd "$(dirname "$0")" && pwd)"
tar czf /tmp/app.tgz --exclude=.git --exclude=logs --exclude=__pycache__ -C "$HERE/.." .
aws s3 cp /tmp/app.tgz "s3://$BUCKET/code/app.tgz" >/dev/null
echo "Code uploaded. On the master run: sudo bash /opt/sparkapp/code/deploy/update_app.sh"
