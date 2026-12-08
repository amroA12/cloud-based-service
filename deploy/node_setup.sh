#!/bin/bash
# EC2 user-data: installs Spark on one node (Amazon Linux 2023) and starts it as a service.
# setup_aws.sh fills the values below before launching the instance.
ROLE="__ROLE__"            # master | worker
MASTER_IP="__MASTER_IP__"  # private IP of the master (workers only)
BUCKET="__BUCKET__"
REGION="__REGION__"
WORKER_CORES=2
WORKER_MEMORY=3g

set -euxo pipefail
exec > /var/log/spark-setup.log 2>&1

SPARK_VERSION=3.5.1
APP=/opt/sparkapp

dnf install -y java-17-amazon-corretto-headless python3.11 python3.11-pip git

# ---- Spark + the S3 connector (s3a) ----
# the first node downloads Spark from Apache (slow) and keeps a copy in S3; the next nodes take it from S3
SPARK_DIR=spark-${SPARK_VERSION}-bin-hadoop3
cd /opt
if aws s3 cp "s3://${BUCKET}/cache/spark.tgz" /opt/spark-cache.tgz --region "$REGION"; then
  tar xzf spark-cache.tgz && rm spark-cache.tgz
else
  curl -fsSL -o spark.tgz "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/${SPARK_DIR}.tgz"
  tar xzf spark.tgz && rm spark.tgz
  MVN=https://repo1.maven.org/maven2
  curl -fsSL -o /opt/${SPARK_DIR}/jars/hadoop-aws-3.3.4.jar "$MVN/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"
  curl -fsSL -o /opt/${SPARK_DIR}/jars/aws-java-sdk-bundle-1.12.262.jar "$MVN/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"
  tar czf /tmp/spark-cache.tgz -C /opt ${SPARK_DIR}
  aws s3 cp /tmp/spark-cache.tgz "s3://${BUCKET}/cache/spark.tgz" --region "$REGION" || true
  rm -f /tmp/spark-cache.tgz
fi
ln -sfn /opt/${SPARK_DIR} /opt/spark
cat > /opt/spark/conf/spark-defaults.conf <<EOF
spark.ui.killEnabled false
spark.hadoop.fs.s3a.endpoint s3.${REGION}.amazonaws.com
EOF

# ---- same Python on every node (used by the driver and the executors) ----
mkdir -p $APP/logs
python3.11 -m venv $APP/venv
$APP/venv/bin/pip install --upgrade pip
$APP/venv/bin/pip install numpy==1.26.4 pandas==2.2.3 pyarrow==17.0.0
chown -R ec2-user:ec2-user $APP /opt/spark-${SPARK_VERSION}-bin-hadoop3

TOKEN=$(curl -fsS -X PUT http://169.254.169.254/latest/api/token -H "X-aws-ec2-metadata-token-ttl-seconds: 300")
MY_IP=$(curl -fsS -H "X-aws-ec2-metadata-token: $TOKEN" http://169.254.169.254/latest/meta-data/local-ipv4)

if [ "$ROLE" = "master" ]; then
  # Spark master
  cat > /etc/systemd/system/spark-master.service <<EOF
[Unit]
Description=Spark master
After=network-online.target
[Service]
User=ec2-user
Environment=SPARK_LOCAL_IP=${MY_IP}
ExecStart=/opt/spark/bin/spark-class org.apache.spark.deploy.master.Master --host ${MY_IP} --port 7077 --webui-port 8080
Restart=always
[Install]
WantedBy=multi-user.target
EOF

  # the web application
  # the code is uploaded to S3 by setup_aws.sh (works for private repos too)
  mkdir -p $APP/code
  aws s3 cp "s3://${BUCKET}/code/app.tgz" /tmp/app.tgz --region "$REGION"
  tar xzf /tmp/app.tgz -C $APP/code
  chown -R ec2-user:ec2-user $APP
  $APP/venv/bin/pip install -r $APP/code/requirements.txt
  cat > /etc/sparkapp.env <<EOF
REGION=${REGION}
AWS_DEFAULT_REGION=${REGION}
BUCKET=${BUCKET}
SPARK_MASTER=spark://${MY_IP}:7077
SPARK_MASTER_UI=http://${MY_IP}:8080
SPARK_HOME=/opt/spark
SPARK_LOCAL_IP=${MY_IP}
PYSPARK_PYTHON=${APP}/venv/bin/python
CORES_PER_WORKER=${WORKER_CORES}
EXECUTOR_MEMORY=2g
DRIVER_MEMORY=2g
PARTITIONS=64
LOG_DIR=${APP}/logs
EOF
  cat > /etc/systemd/system/sparkapp.service <<EOF
[Unit]
Description=Spark data service (Streamlit)
After=spark-master.service
[Service]
User=ec2-user
WorkingDirectory=${APP}/code
EnvironmentFile=/etc/sparkapp.env
ExecStart=${APP}/venv/bin/streamlit run app.py --server.port 8501 --server.address 0.0.0.0 --server.headless true
Restart=always
KillMode=process
[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable --now spark-master sparkapp
else
  cat > /etc/systemd/system/spark-worker.service <<EOF
[Unit]
Description=Spark worker
After=network-online.target
[Service]
User=ec2-user
Environment=SPARK_LOCAL_IP=${MY_IP}
ExecStart=/opt/spark/bin/spark-class org.apache.spark.deploy.worker.Worker --host ${MY_IP} --cores ${WORKER_CORES} --memory ${WORKER_MEMORY} --webui-port 8081 spark://${MASTER_IP}:7077
Restart=always
RestartSec=10
[Install]
WantedBy=multi-user.target
EOF
  systemctl daemon-reload
  systemctl enable --now spark-worker
fi
echo "SETUP DONE ($ROLE)"
