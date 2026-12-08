#!/bin/bash
# Start / stop / show the project instances (run in AWS CloudShell).
#   bash deploy/cluster.sh status
#   bash deploy/cluster.sh start            # master + all workers
#   bash deploy/cluster.sh start 4          # master + 4 workers only
#   bash deploy/cluster.sh stop             # stop everything (no compute cost while stopped)
#   bash deploy/cluster.sh terminate        # delete the instances for good
set -euo pipefail
export AWS_DEFAULT_REGION="${REGION:-$(aws configure get region || echo eu-north-1)}"

ids() {  # name states
  aws ec2 describe-instances --filters Name=tag:Project,Values=spark-project Name=tag:Name,Values=$1 \
    Name=instance-state-name,Values=$2 --query 'Reservations[].Instances[].InstanceId' --output text
}

case "${1:-status}" in
  status)
    aws ec2 describe-instances --filters Name=tag:Project,Values=spark-project \
      Name=instance-state-name,Values=pending,running,stopping,stopped \
      --query 'Reservations[].Instances[].[Tags[?Key==`Name`]|[0].Value,InstanceId,InstanceType,State.Name,PrivateIpAddress,PublicIpAddress]' \
      --output table
    ;;
  start)
    M=$(ids spark-master stopped,running)
    W=$(ids spark-worker stopped,running | tr '\t' '\n' | head -n "${2:-100}" | tr '\n' ' ')
    aws ec2 start-instances --instance-ids $M $W >/dev/null
    aws ec2 wait instance-running --instance-ids $M $W
    IP=$(aws ec2 describe-instances --instance-ids $M --query 'Reservations[0].Instances[0].PublicIpAddress' --output text)
    echo "Started. In ~1 minute open http://$IP:8501  (Spark master: http://$IP:8080)"
    ;;
  stop)
    ALL="$(ids spark-master running,pending) $(ids spark-worker running,pending)"
    if [ -n "${ALL// /}" ]; then aws ec2 stop-instances --instance-ids $ALL >/dev/null; fi
    echo "Stopping all instances."
    ;;
  terminate)
    read -r -p "Delete ALL project instances for good? type yes: " ok
    [ "$ok" = "yes" ] || exit 1
    ALL="$(ids spark-master pending,running,stopped) $(ids spark-worker pending,running,stopped)"
    if [ -n "${ALL// /}" ]; then aws ec2 terminate-instances --instance-ids $ALL >/dev/null; fi
    echo "Terminating."
    ;;
  *) echo "usage: $0 status|start [n]|stop|terminate"; exit 2 ;;
esac
