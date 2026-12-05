# API-driven Cloud Native DataOps - Bank Marketing

AIMLCZG549 **API-driven Cloud Native Solutions**, Assignment I.

A cloud-based data pipeline that ingests the UCI Bank Marketing dataset, preprocesses
it, runs exploratory data analysis, and saves the results to S3. **Prefect Cloud**
schedules the pipeline every 2 minutes, logs every step and shows it on a dashboard.
The pipeline runs on an **AWS EC2** worker. Application details are read through the
**Prefect Cloud REST API**.

## Architecture

```
GitHub repo ──(code pulled each run)──┐
                                      ▼
Prefect Cloud  ── schedule (2 min) ──► Prefect worker on EC2 (t3.small)
  dashboard, logs,                     │   ingest → preprocess → EDA → save
  artifacts, REST API ◄── logs ────────┘        │                     │
        ▲                                       ▼                     ▼
   Postman / app_details.py           s3://<bucket>/raw/   s3://<bucket>/outputs/<run>/
```

## Business problem (1.1)

A Portuguese bank sells term deposits through phone campaigns, and most calls fail.
The goal is to understand which customers are likely to subscribe (target `y`) so that
the bank can call them first and reduce wasted calls. Only about 11.7% of customers
subscribe, so the classes are imbalanced.

## What the pipeline does

| Activity | Implementation (`pipeline.py`) |
|---|---|
| 1.2 Ingestion | Reads `bank-full.csv` (45,211 rows × 17 columns) from S3 and logs its shape and columns |
| 1.3 Preprocessing | Summary statistics, data types, `"unknown"` → missing, 5% simulated missing values in `age`/`balance`/`campaign` (fixed seed), median imputation for numeric columns, mode for categorical, MinMax normalization |
| 1.4 EDA | Pearson correlation heatmap, point-biserial and ANOVA (numeric vs `y`), chi-square and Cramér's V (categorical vs `y`), binning (age groups, balance quartiles), encoding (binary, ordinal, one-hot), feature importance (Random Forest and mutual information), univariate and bivariate charts |
| 1.5 DataOps | Prefect flow with 4 tasks, a deployment on a 120-second interval, logs and artifacts in Prefect Cloud, outputs in S3 |

Each run writes `summary.json`, `correlation_matrix.csv` and 6 charts to
`outputs/<timestamp>/`. The cleaned and normalized datasets are overwritten in
`latest/`, so the bucket stays small even with a run every 2 minutes.

> The dataset has no missing numeric values, so 5% of three numeric columns are
> blanked out on purpose to demonstrate imputation. `duration` comes out as the top
> feature, but it is only known after a call ends, so a real model should not use it.

## Setup

### 1. Run once on your laptop (optional)
```bash
pip install -r requirements.txt
mkdir data   # copy bank-full.csv into data/
python pipeline.py --data-source data/bank-full.csv     # results go to results/
```

### 2. Prefect Cloud
1. Sign up at https://app.prefect.cloud (free) and create a workspace.
2. Create an API key: profile icon → **API keys**.

### 3. AWS (lab account)
1. **S3:** create a bucket, for example `bank-dataops-<yourname>`, and upload the dataset
   to `raw/bank-full.csv`.
2. **EC2:** launch a **t3.small** with **Amazon Linux 2023**, 8 GB disk, and an IAM
   instance profile that can read and write S3 (in AWS Academy labs, choose
   `LabInstanceProfile`). Allow SSH (port 22) from your IP only.

### 4. EC2 worker
```bash
ssh -i key.pem ec2-user@<ec2-public-ip>
sudo dnf install -y git
git clone https://github.com/2025aa05560-madhu/api-driven-cloud-native.git
cd api-driven-cloud-native
bash ec2/setup.sh                 # add --docker for the Docker version
source ~/venv/bin/activate
prefect cloud login -k <YOUR_PREFECT_API_KEY>

prefect work-pool create ec2-process-pool --type process
python deploy.py --bucket bank-dataops-<yourname> --region us-east-1

# start the worker as a service (restarts automatically when the instance starts)
sudo cp ec2/prefect-worker.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now prefect-worker
```
Open Prefect Cloud → **Deployments** → `bank-pipeline-every-2-min`. A new run starts every
2 minutes. **Runs** shows each run's logs, and **Artifacts** shows the run summary,
missing-values table and feature-importance table.

### Docker version (optional, more "cloud native")
```bash
bash ec2/setup.sh --docker        # installs Docker and builds bank-pipeline:latest
# log out and back in, then:
prefect work-pool create ec2-docker-pool --type docker
python deploy.py --bucket bank-dataops-<yourname> --docker
# edit ec2/prefect-worker.service: --pool ec2-docker-pool, then install it as above
```
Each run then starts in a fresh container. If the container can't get AWS credentials,
set the instance's metadata hop limit to 2:
`aws ec2 modify-instance-metadata-options --instance-id <id> --http-put-response-hop-limit 2`.

## API access (Sub-Objective 2)

- `api/app_details.py` prints flows, deployments (with schedule), recent runs and work
  pools from the Prefect REST API: `python api/app_details.py`.
- `api/prefect-cloud-api.postman_collection.json` has 11 requests to import into Postman.
  Set `account_id`, `workspace_id` and `api_key` in the collection variables. You can find
  the account and workspace IDs in the URL of the Prefect Cloud dashboard. The collection
  includes tests for status 200 and two failure cases (404 and 401).

## Cost and clean-up

A t3.small costs about $0.02 per hour, so even left on for 3 weeks it uses a small part of
a $35 lab budget. **Stop** the instance when you're not using it. After you submit, turn off the
deployment's schedule in the Prefect UI, terminate the instance and empty the bucket.

## Repository layout

```
pipeline.py        Prefect flow: ingest, preprocess, EDA, save
deploy.py          creates the 2-minute deployment
Dockerfile         runtime image for the Docker worker
requirements.txt
ec2/setup.sh       one-time EC2 setup
ec2/prefect-worker.service   systemd unit for the worker
api/app_details.py           reads app details from the REST API
api/prefect-cloud-api.postman_collection.json
```
