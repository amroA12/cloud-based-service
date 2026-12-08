#!/bin/bash
# Run ON THE MASTER (EC2 Instance Connect) after deploy/push_code.sh:
#   sudo bash /opt/sparkapp/code/deploy/update_app.sh
set -euo pipefail
set -a; . /etc/sparkapp.env; set +a
aws s3 cp "s3://${BUCKET}/code/app.tgz" /tmp/app.tgz --region "$REGION"
tar xzf /tmp/app.tgz -C /opt/sparkapp/code
chown -R ec2-user:ec2-user /opt/sparkapp/code
/opt/sparkapp/venv/bin/pip install -q -r /opt/sparkapp/code/requirements.txt
systemctl restart sparkapp
echo "App updated and restarted."
