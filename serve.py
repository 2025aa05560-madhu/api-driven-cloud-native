"""
Run the pipeline on this machine every 2 minutes (activity 1.5), reporting to
Prefect Cloud. No work pool or separate worker is needed: this script creates the
deployment in Prefect Cloud and executes each scheduled run itself.

    source venv/bin/activate
    prefect cloud login          # once
    python serve.py              # keep this terminal open; Ctrl+C to stop

Runs, logs and artifacts appear in Prefect Cloud under
Deployments -> bank-marketing-dataops/bank-pipeline-local-every-2-min.
"""

from pathlib import Path

from pipeline import bank_marketing_pipeline

BASE = Path(__file__).resolve().parent
DATA = BASE / "data" / "bank-full.csv"
RESULTS = BASE / "results"

if __name__ == "__main__":
    if not DATA.exists():
        raise SystemExit(f"Dataset not found at {DATA}. Put bank-full.csv in the data/ folder.")
    RESULTS.mkdir(exist_ok=True)
    print(f"Serving every 2 minutes | data={DATA} | results={RESULTS}")
    bank_marketing_pipeline.serve(
        name="bank-pipeline-local-every-2-min",
        interval=120,
        parameters={"data_source": str(DATA), "output_bucket": "",
                    "output_dir": str(RESULTS)},
        tags=["assignment-1", "dataops", "bank-marketing", "local"],
        description="Ingest -> preprocess -> EDA -> save, every 2 minutes on the local machine",
    )
