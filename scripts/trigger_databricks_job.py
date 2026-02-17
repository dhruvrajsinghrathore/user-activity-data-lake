#!/usr/bin/env python3
import argparse
import os
import sys
import requests


def main() -> None:
    parser = argparse.ArgumentParser(description="Trigger a Databricks job run")
    parser.add_argument("--job-id", type=int, required=False)
    parser.add_argument("--host", default=os.getenv("DATABRICKS_HOST"))
    parser.add_argument("--token", default=os.getenv("DATABRICKS_TOKEN"))
    args = parser.parse_args()

    job_id = args.job_id or os.getenv("DATABRICKS_JOB_ID")
    if not args.host or not args.token or not job_id:
        print("Missing DATABRICKS_HOST, DATABRICKS_TOKEN, or DATABRICKS_JOB_ID", file=sys.stderr)
        sys.exit(1)

    url = f"{args.host.rstrip('/')}/api/2.1/jobs/run-now"
    response = requests.post(
        url,
        headers={"Authorization": f"Bearer {args.token}"},
        json={"job_id": int(job_id)},
        timeout=30,
    )

    if response.status_code >= 300:
        print(f"Databricks trigger failed: {response.status_code} {response.text}", file=sys.stderr)
        sys.exit(1)

    payload = response.json()
    print(f"Triggered Databricks run_id={payload.get('run_id')} for job_id={job_id}")


if __name__ == "__main__":
    main()
