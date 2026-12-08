#!/bin/bash
# Run a project script ON THE MASTER with the app settings, e.g.:
#   bash /opt/sparkapp/code/deploy/run.sh tools/get_covertype.py --out /opt/sparkapp/covertype.csv
#   bash /opt/sparkapp/code/deploy/run.sh tools/add_dataset.py /opt/sparkapp/covertype.csv
#   bash /opt/sparkapp/code/deploy/run.sh bench.py --job <job id>
set -euo pipefail
set -a; . /etc/sparkapp.env; set +a
cd /opt/sparkapp/code
exec /opt/sparkapp/venv/bin/python "$@"
