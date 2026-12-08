#!/bin/bash
# Creates everything the project needs on AWS. Run it in AWS CloudShell:
#   bash deploy/setup_aws.sh
# Creates: S3 bucket, 2 DynamoDB tables, an IAM role for the instances,
# a security group, 1 master instance and N worker instances (Spark standalone).
set -euo pipefail

REGION="${REGION:-$(aws configure get region || true)}"
REGION="${REGION:-eu-north-1}"
WORKERS="${WORKERS:-8}"
MASTER_TYPE="${MASTER_TYPE:-m7i-flex.large}"
WORKER_TYPE="${WORKER_TYPE:-c7i-flex.large}"
NAME=spark-project
export AWS_DEFAULT_REGION=$REGION

ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
BUCKET="${BUCKET:-spark-data-${ACCOUNT}-${REGION}}"
HERE="$(cd "$(dirname "$0")" && pwd)"
echo "Region: $REGION   Bucket: $BUCKET   Workers: $WORKERS"

# ---------- S3 ----------
if ! aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  if [ "$REGION" = "us-east-1" ]; then
    aws s3api create-bucket --bucket "$BUCKET"
  else
    aws s3api create-bucket --bucket "$BUCKET" --create-bucket-configuration LocationConstraint="$REGION"
  fi
fi
echo "S3 bucket ready"

# ---------- upload the code (the master downloads it from S3) ----------
tar czf /tmp/app.tgz --exclude=.git --exclude=logs --exclude=__pycache__ -C "$HERE/.." .
aws s3 cp /tmp/app.tgz "s3://$BUCKET/code/app.tgz" >/dev/null
echo "Code uploaded"

# ---------- DynamoDB (dataset and job history) ----------
for t in datasets:dataset_id jobs:job_id; do
  table=${t%%:*}; key=${t##*:}
  if ! aws dynamodb describe-table --table-name "$table" >/dev/null 2>&1; then
    aws dynamodb create-table --table-name "$table" \
      --attribute-definitions AttributeName=$key,AttributeType=S \
      --key-schema AttributeName=$key,KeyType=HASH --billing-mode PAY_PER_REQUEST >/dev/null
  fi
done
aws dynamodb wait table-exists --table-name datasets
aws dynamodb wait table-exists --table-name jobs
echo "DynamoDB tables ready"

# ---------- IAM role so the instances can use S3 and DynamoDB without keys ----------
ROLE=${NAME}-ec2-role
if ! aws iam get-role --role-name $ROLE >/dev/null 2>&1; then
  aws iam create-role --role-name $ROLE --assume-role-policy-document '{
    "Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}' >/dev/null
fi
aws iam put-role-policy --role-name $ROLE --policy-name ${NAME}-access --policy-document "{
  \"Version\":\"2012-10-17\",\"Statement\":[
   {\"Effect\":\"Allow\",\"Action\":[\"s3:*\"],\"Resource\":[\"arn:aws:s3:::${BUCKET}\",\"arn:aws:s3:::${BUCKET}/*\"]},
   {\"Effect\":\"Allow\",\"Action\":[\"dynamodb:GetItem\",\"dynamodb:PutItem\",\"dynamodb:Scan\",\"dynamodb:Query\",\"dynamodb:UpdateItem\",\"dynamodb:DescribeTable\"],
    \"Resource\":[\"arn:aws:dynamodb:${REGION}:${ACCOUNT}:table/datasets\",\"arn:aws:dynamodb:${REGION}:${ACCOUNT}:table/jobs\"]}]}"
if ! aws iam get-instance-profile --instance-profile-name $ROLE >/dev/null 2>&1; then
  aws iam create-instance-profile --instance-profile-name $ROLE >/dev/null
  aws iam add-role-to-instance-profile --instance-profile-name $ROLE --role-name $ROLE
  sleep 15   # the new profile needs a few seconds before EC2 can use it
fi
echo "IAM role ready"

# ---------- network ----------
VPC=$(aws ec2 describe-vpcs --filters Name=isDefault,Values=true --query 'Vpcs[0].VpcId' --output text)
if [ "$VPC" = "None" ]; then echo "No default VPC in $REGION"; exit 1; fi
SG=$(aws ec2 describe-security-groups --filters Name=group-name,Values=${NAME}-sg Name=vpc-id,Values=$VPC \
     --query 'SecurityGroups[0].GroupId' --output text)
if [ "$SG" = "None" ]; then
  SG=$(aws ec2 create-security-group --group-name ${NAME}-sg --description "Spark project" --vpc-id $VPC \
       --query GroupId --output text)
  # the nodes talk to each other freely (Spark ports), nothing else can reach 7077
  aws ec2 authorize-security-group-ingress --group-id $SG --ip-permissions \
    "IpProtocol=-1,UserIdGroupPairs=[{GroupId=$SG}]" >/dev/null
  # web app, Spark master UI, Spark job UI, SSH (EC2 Instance Connect)
  for p in 8501 8080 4040 22; do
    aws ec2 authorize-security-group-ingress --group-id $SG --protocol tcp --port $p --cidr 0.0.0.0/0 >/dev/null
  done
fi
echo "Security group: $SG"

AMI=$(aws ssm get-parameter --name /aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64 \
      --query Parameter.Value --output text)

userdata() {  # role master_ip
  sed -e "s|__ROLE__|$1|" -e "s|__MASTER_IP__|$2|" \
      -e "s|__BUCKET__|$BUCKET|" -e "s|__REGION__|$REGION|" "$HERE/node_setup.sh" > /tmp/userdata-$1.sh
  echo /tmp/userdata-$1.sh
}

launch() {  # role type count master_ip
  aws ec2 run-instances --image-id $AMI --instance-type $2 --count $3 \
    --security-group-ids $SG --iam-instance-profile Name=$ROLE \
    --user-data file://$(userdata $1 $4) \
    --block-device-mappings 'DeviceName=/dev/xvda,Ebs={VolumeSize=20,VolumeType=gp3}' \
    --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=spark-$1},{Key=Project,Value=$NAME}]" \
    --query 'Instances[].InstanceId' --output text
}

# ---------- master ----------
MASTER_ID=$(aws ec2 describe-instances --filters Name=tag:Name,Values=spark-master \
  Name=instance-state-name,Values=pending,running,stopped --query 'Reservations[0].Instances[0].InstanceId' --output text)
if [ "$MASTER_ID" = "None" ]; then
  MASTER_ID=$(launch master $MASTER_TYPE 1 none)
fi
aws ec2 wait instance-running --instance-ids $MASTER_ID
MASTER_IP=$(aws ec2 describe-instances --instance-ids $MASTER_ID --query 'Reservations[0].Instances[0].PrivateIpAddress' --output text)
echo "Master: $MASTER_ID ($MASTER_IP)"

# ---------- workers ----------
HAVE=$(aws ec2 describe-instances --filters Name=tag:Name,Values=spark-worker \
  Name=instance-state-name,Values=pending,running,stopped --query 'length(Reservations[].Instances[])' --output text)
NEED=$((WORKERS - HAVE))
if [ $NEED -gt 0 ]; then
  launch worker $WORKER_TYPE $NEED $MASTER_IP >/dev/null
fi
echo "Workers: $WORKERS"

PUBLIC=$(aws ec2 describe-instances --instance-ids $MASTER_ID --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)
cat <<EOF

==========================================================
 Done. The instances need about 5 minutes to install Spark.
 Web app:        http://$PUBLIC:8501
 Spark master:   http://$PUBLIC:8080   (workers appear here)
 Bucket:         $BUCKET
 Stop everything when you finish:  bash deploy/cluster.sh stop
==========================================================
EOF
