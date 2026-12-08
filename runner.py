"""Background runner for one job: python runner.py <job_id>"""
import sys

import sparkrun

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: python runner.py <job_id>")
        sys.exit(2)
    job = sparkrun.run_job(sys.argv[1])
    print(f"{job['job_id']}: {job['status']}")
    sys.exit(0 if job["status"] == "completed" else 1)
