# API-driven Cloud Native DataOps - Bank Marketing

**Course:** AIMLCZG549 - API-driven Cloud Native Solutions (BITS Pilani WILP)
**Assignment:** Assignment I - Cloud-based Data Science application with a DataOps
pipeline and API access

A data pipeline that ingests the UCI Bank Marketing dataset, preprocesses it, runs
exploratory data analysis (EDA) and saves the results. **Prefect Cloud** schedules the
pipeline every 2 minutes, records every run and its logs, and shows them on a cloud
dashboard. Application details (flows, deployments, runs, logs, artifacts) are read
through the **Prefect Cloud REST API** and tested with Postman.

---

## Progress

| # | Activity | Status |
|---|---|---|
| 1.1 | Business understanding | Done |
| 1.2 | Data ingestion (UCI Bank Marketing, 45,211 rows) | Done |
| 1.3 | Data pre-processing | Done |
| 1.4 | Exploratory data analysis | Done |
| 1.5 | DataOps: automated pipeline, every 2 minutes, logs on a cloud dashboard | Done (running on Prefect Cloud) |
| 3.1 | Retrieve application details via built-in APIs | Done (Prefect Cloud REST API, all calls HTTP 200) |
| 3.2 | Display at least four application details | Done (`api/app_details.py` shows five) |
| 3.3 | API testing and documentation with an API client | Done (Postman: requests 1-7 → 200, 8 → 404, 9 → 401) |

---

## Architecture (as deployed)

```
   GitHub repo (code + dataset)
            │
            ▼
   ┌───────────────────────┐   creates deployment, reports    ┌──────────────────────────┐
   │ Local machine (Mac)   │   every run, logs, artifacts     │ Prefect Cloud            │
   │ python serve.py       │ ───────────────────────────────► │ • 2-minute schedule      │
   │  ingest → preprocess  │ ◄─────────────────────────────── │ • dashboard, run history │
   │  → EDA → save         │   "run now" every 2 minutes      │ • logs and artifacts     │
   │ results/outputs/<run> │                                  │ • REST API               │
   └───────────────────────┘                                  └────────────▲─────────────┘
                                                                           │
                                                     Postman / api/app_details.py
```

Prefect Cloud is the orchestration layer: it holds the deployment and its schedule,
triggers every run, stores the logs, and serves the dashboard and the REST API.
`serve.py` executes each run on the local machine.

---

## 1.1 Business understanding

A Portuguese bank sells term deposits through phone campaigns, and most calls fail.
The goal is to find which customers are likely to subscribe (target `y` = yes/no), so
the bank can call them first, cut wasted calls and raise its conversion rate.

## 1.2 Data ingestion

- **Dataset:** UCI Machine Learning Repository - *Bank Marketing* (`bank-full.csv`),
  stored in `data/bank-full.csv`.
- **Size:** 45,211 rows × 17 columns (7 numeric, 9 categorical plus the target), semicolon-separated.
- **Ingest task:** reads the file (a local path, an `http(s)` URL or `s3://` all work),
  detects the separator, checks that all expected columns are present and logs the shape.

## 1.3 Data pre-processing

| Step | What the pipeline does |
|---|---|
| Summary statistics | `describe()` for numeric columns, value counts for `job`, `education`, `y` |
| Data types | Logs the type of every column |
| Missing values | `"unknown"` in `job` (288) and `education` (1,857) is treated as missing |
| Simulated numeric gaps | The dataset has no missing numeric values, so 5% of `age`, `balance` and `campaign` are blanked with a fixed seed (42) to demonstrate imputation |
| Imputation | Numeric → **median** (age 39, balance 449, campaign 2); categorical → **mode** (job blue-collar, education secondary). Missing after imputation: **0** |
| "unknown" kept as a category | In `poutcome` (36,959 rows, 82%) and `contact` (13,020 rows) "unknown" means "no previous campaign" or "not recorded", so it is kept as its own level instead of imputed |
| Normalization | **MinMaxScaler** scales all numeric columns to 0–1 (before and after stats are logged) |

## 1.4 Exploratory data analysis

| Step | What the pipeline does |
|---|---|
| Correlation coefficients | Pearson matrix of numeric features plus a heatmap |
| Numeric vs categorical | Point-biserial correlation and ANOVA F-test of each numeric feature against `y` |
| Categorical vs categorical | Chi-square test and Cramér's V of each categorical feature against `y` |
| Binning | `age` → 18–30 / 31–45 / 46–60 / 60+; `balance` → quartiles |
| Encoding | Binary yes/no → 0/1, `education` → ordinal, other categoricals → one-hot (44 features) |
| Feature importance | Random Forest importances (balanced classes) plus mutual information |
| Univariate charts | Histograms of age, balance, duration; counts of `y`, job, marital |
| Bivariate charts | Duration vs `y` box plot; subscription rate by job, age group and month |

**Key findings on the real data**
- Only **11.7%** of customers subscribed, so the classes are imbalanced.
- Customers **over 60** subscribe at **42%**, and those aged 18–30 at 16.5%, versus about 10% for ages 31–60.
- Subscription rises with balance: **7.4%** in the lowest quartile, **15.9%** in the highest.
- Strongest categorical links to `y` (Cramér's V): `poutcome` 0.31, `month` 0.26, `contact` 0.15, `housing` 0.14.
- Strongest numeric correlation: `pdays` ~ `previous` (0.46).
- Top features (Random Forest): `duration`, `poutcome_success`, `contact_unknown`, `housing`, `pdays`, `age`.
- **Caveat:** `duration` (call length) is only known after the call ends, so it leaks the
  outcome and should be left out of a real predictive model.

## 1.5 DataOps

- **Flow** `bank-marketing-dataops` with four tasks: `ingest-data` → `preprocess-data`
  → `exploratory-data-analysis` → `save-outputs` (with retries on I/O tasks).
- **Deployment** `bank-pipeline-local-every-2-min` on a **120-second interval**, created
  by `serve.py`.
- **Logging:** every task writes its results to the Prefect logger, so each run's full
  activity is visible in Prefect Cloud.
- **Artifacts on the dashboard:** `run-summary` (markdown), `missing-values` (table) and
  `feature-importance` (table) are published on every run.
- **Sample:** [`sample_outputs/`](sample_outputs/) holds one run's outputs and the log of
  the first 24 scheduled runs (13:13 to 14:01 IST, 6 December 2026).
- **Outputs:** each run writes `summary.json`, `correlation_matrix.csv` and 6 charts to
  `results/outputs/<timestamp>/`; the cleaned and normalized datasets are refreshed in
  `results/latest/`.

---

## Sub-Objective 2: API access

Base URL: `https://api.prefect.cloud/api/accounts/<account_id>/workspaces/<workspace_id>`,
authenticated with a Prefect API key (`Authorization: Bearer <key>`).

| Application detail | Endpoint |
|---|---|
| Flows | `POST /flows/filter` |
| Deployments and schedule | `POST /deployments/filter`, `GET /deployments/{id}` |
| Recent flow runs and states | `POST /flow_runs/filter`, `POST /flow_runs/count` |
| Logs | `POST /logs/filter` |
| Artifacts | `POST /artifacts/filter` |
| Negative tests | Unknown deployment → **404**, no API key → **401** |

- `api/app_details.py` prints flows, deployments (with schedule), recent runs, artifacts and log lines.
- `api/prefect-cloud-api.postman_collection.json` has 9 requests with status-code tests.
  The account, workspace and deployment IDs are filled in; paste your API key into the
  `api_key` collection variable.

---

## How to run

### Local machine with Prefect Cloud (used for this submission)
Run each line on its own (zsh does not treat a pasted `#` as a comment):
```bash
cd ~/api-driven-cloud-native
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
prefect cloud login
python pipeline.py
python serve.py
```
`prefect cloud login` asks for your API key (Prefect Cloud → profile → API keys).
`python pipeline.py` does one test run. `python serve.py` starts the 2-minute schedule;
keep that terminal open, and run `caffeinate -d` in a second terminal so the Mac stays
awake. Press `Ctrl+C` to stop.

### Alternative: EC2 worker and S3 (if your AWS account allows EC2)
`deploy.py`, `Dockerfile` and `ec2/` contain an EC2 version: the dataset and outputs in
S3, and a Prefect worker on EC2 (process or Docker), run as a systemd service.
```bash
bash ec2/setup.sh
prefect cloud login
prefect work-pool create ec2-process-pool --type process
python deploy.py --bucket <bucket> --region <region>
sudo cp ec2/prefect-worker.service /etc/systemd/system/ && sudo systemctl enable --now prefect-worker
```

---

## Decisions and issues along the way

- **Orchestrator:** Prefect, because the assignment asks for built-in APIs covering
  "flow" and "deployment", which are Prefect's own terms, and Prefect Cloud provides the
  cloud dashboard and REST API for free.
- **Dataset:** UCI Bank Marketing, reused from the earlier *Classification Models
  Comparison App* project; a clear business problem and a good mix of column types.
- **Real-data fix:** `"unknown"` in `poutcome`/`contact` is kept as a category, because
  imputing 82% of a column with its mode would distort it.
- **S3 output size:** with a run every 2 minutes, only small files are kept per run; the
  ~5 MB datasets are overwritten in `latest/`.
- **EC2 blocked:** launching EC2 in the BITS AWS lab account failed with
  `ec2:RunInstances ... explicit deny in a service control policy` (region ap-south-1).
  The EC2 files are kept as a documented alternative.
- **Prefect free tier:** since July 2025 the free Hobby tier favours Prefect-managed
  execution, so the pipeline is served from the local machine with `flow.serve()`,
  which Prefect Cloud accepts on the free tier.

---

## Repository layout

```
pipeline.py        Prefect flow: ingest, preprocess, EDA, save
serve.py           runs the 2-minute schedule on the local machine (used)
deploy.py          creates the 2-minute deployment for an EC2 worker (alternative)
data/bank-full.csv dataset (UCI Bank Marketing)
sample_outputs/    outputs of one scheduled run + log of 24 runs
requirements.txt
Dockerfile         runtime image for a Docker worker (alternative)
ec2/setup.sh       one-time EC2 setup (alternative)
ec2/prefect-worker.service   systemd unit for the EC2 worker (alternative)
api/app_details.py           reads application details from the REST API
api/prefect-cloud-api.postman_collection.json   Postman tests
```

## Team

| Member | BITS ID | Contribution |
|---|---|---|
| Bolla Madhu Babu | 2025AA05560 | Pipeline design and Prefect flow (`pipeline.py`), Prefect Cloud setup and 2-minute deployment (`serve.py`, activity 1.5), GitHub repository, report compilation |
| Vatturi Sai Pavan Kumar | 2025AB05267 | Business understanding and dataset selection (1.1, 1.2), data pre-processing (1.3) |
| Bommareddy Veera Jaideep Reddy | 2025AA05628 | Exploratory data analysis (1.4): correlations, statistical tests, binning, encoding, feature importance, charts |
| Dharmendra Prasad | 2025AB05271 | API access (`api/app_details.py`), Postman collection, testing and documentation (3.1-3.3), video demonstration |
