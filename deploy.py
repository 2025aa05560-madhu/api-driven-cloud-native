"""
Create the Prefect deployment that runs the pipeline every 2 minutes (activity 1.5).

The worker on EC2 pulls the code from GitHub at the start of every run, so after a
`git push` the next scheduled run already uses the new code.

Examples (run on EC2 after `prefect cloud login`):
    # plain process worker
    python deploy.py --bucket my-bank-dataops-bucket
    # Docker worker (image built from the Dockerfile in this repo)
    python deploy.py --bucket my-bank-dataops-bucket --docker
"""

import argparse

from prefect import flow

REPO_URL = "https://github.com/2025aa05560-madhu/api-driven-cloud-native.git"
ENTRYPOINT = "pipeline.py:bank_marketing_pipeline"

parser = argparse.ArgumentParser()
parser.add_argument("--bucket", required=True, help="S3 bucket holding raw/ and outputs/")
parser.add_argument("--data-key", default="raw/bank-full.csv", help="dataset key in the bucket")
parser.add_argument("--region", default="us-east-1", help="AWS region of the bucket")
parser.add_argument("--interval", type=int, default=120, help="schedule in seconds")
parser.add_argument("--branch", default="main")
parser.add_argument("--docker", action="store_true", help="deploy to the Docker work pool")
parser.add_argument("--pool", default=None, help="work pool name (overrides the default)")
args = parser.parse_args()

pool = args.pool or ("ec2-docker-pool" if args.docker else "ec2-process-pool")
job_variables = {"env": {"AWS_DEFAULT_REGION": args.region}}
extra = {}
if args.docker:
    job_variables["image_pull_policy"] = "Never"  # image is built locally on EC2
    extra = {"image": "bank-pipeline:latest", "build": False, "push": False}

source = flow.from_source(source=REPO_URL, entrypoint=ENTRYPOINT)
deployment_id = source.deploy(
    name="bank-pipeline-every-2-min",
    work_pool_name=pool,
    interval=args.interval,
    parameters={
        "data_source": f"s3://{args.bucket}/{args.data_key}",
        "output_bucket": args.bucket,
    },
    job_variables=job_variables,
    concurrency_limit=1,  # never overlap runs
    tags=["assignment-1", "dataops", "bank-marketing"],
    description="Ingest -> preprocess -> EDA -> save to S3, every 2 minutes",
    **extra,
)
print(f"Deployment created: {deployment_id} (pool={pool}, every {args.interval}s)")
