"""
Bank Marketing DataOps pipeline (Prefect flow)

Course : AIMLCZG549 - API-driven Cloud Native Solutions, Assignment I
Problem: Predict whether a bank customer will subscribe to a term deposit (target: y)
Data   : UCI Bank Marketing "bank-full.csv" (45,211 rows, 17 columns)

Flow:  ingest -> preprocess (1.3) -> eda (1.4) -> save_outputs
Every task logs its activity to Prefect Cloud; key results are also published
as Prefect artifacts so they appear on the cloud dashboard.

Run once locally :  python pipeline.py --data-source data/bank-full.csv
Scheduled runs   :  see serve.py (every 2 minutes, reported to Prefect Cloud);
                    deploy.py is the alternative EC2 worker deployment
"""

import argparse
import io
import json
import os
from datetime import datetime, timezone

import matplotlib

matplotlib.use("Agg")  # no display on EC2 / Docker
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import seaborn as sns
from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact, create_table_artifact
from scipy import stats
from sklearn.ensemble import RandomForestClassifier
from sklearn.feature_selection import mutual_info_classif
from sklearn.preprocessing import MinMaxScaler

TARGET = "y"
NUMERIC_COLS = ["age", "balance", "day", "duration", "campaign", "pdays", "previous"]
CATEGORICAL_COLS = ["job", "marital", "education", "default", "housing",
                    "loan", "contact", "month", "poutcome"]
BINARY_COLS = ["default", "housing", "loan"]
EDUCATION_ORDER = {"primary": 1, "secondary": 2, "tertiary": 3}
# bank-full has no missing numeric values, so we blank out a small, fixed share of
# these columns (documented in the report) to demonstrate numeric imputation.
SIMULATED_MISSING_COLS = ["age", "balance", "campaign"]
SIMULATED_MISSING_RATE = 0.05
RANDOM_SEED = 42
# 'unknown' means a genuinely missing value in these columns. In 'poutcome' and
# 'contact' it is a real category (e.g. not contacted in a previous campaign), so
# it is kept as its own level instead of being imputed.
UNKNOWN_AS_MISSING_COLS = ["job", "education"]


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def _split_s3(uri: str):
    bucket, _, key = uri.replace("s3://", "", 1).partition("/")
    return bucket, key


def _read_bytes(source: str) -> bytes:
    """Read the dataset from S3 (s3://bucket/key), an http(s) URL or a local path."""
    if source.startswith("s3://"):
        import boto3

        bucket, key = _split_s3(source)
        return boto3.client("s3").get_object(Bucket=bucket, Key=key)["Body"].read()
    if source.startswith(("http://", "https://")):
        from urllib.request import urlopen

        with urlopen(source, timeout=60) as resp:
            return resp.read()
    with open(source, "rb") as fh:
        return fh.read()


def _categorical_columns(df: pd.DataFrame):
    # works for both pandas 2 (object) and pandas 3 (str) string dtypes
    return [c for c in df.columns if not pd.api.types.is_numeric_dtype(df[c])]


def _cramers_v(x: pd.Series, y: pd.Series) -> float:
    table = pd.crosstab(x, y)
    chi2 = stats.chi2_contingency(table)[0]
    n = table.to_numpy().sum()
    r, k = table.shape
    return float(np.sqrt((chi2 / n) / max(1, min(r - 1, k - 1))))


def _save_fig(fig, charts: dict, name: str):
    buf = io.BytesIO()
    fig.tight_layout()
    fig.savefig(buf, format="png", dpi=110)
    plt.close(fig)
    charts[name] = buf.getvalue()


# --------------------------------------------------------------------------- #
# 1.2 Data ingestion
# --------------------------------------------------------------------------- #
@task(name="ingest-data", retries=2, retry_delay_seconds=10)
def ingest(data_source: str) -> pd.DataFrame:
    logger = get_run_logger()
    logger.info("Reading dataset from %s", data_source)
    raw = _read_bytes(data_source)
    first_line = raw.split(b"\n", 1)[0].decode("utf-8", errors="ignore")
    sep = ";" if first_line.count(";") > first_line.count(",") else ","
    df = pd.read_csv(io.BytesIO(raw), sep=sep)
    df.columns = [c.strip().strip('"') for c in df.columns]
    logger.info("Ingested %d rows x %d columns (%.1f KB, separator '%s')",
                df.shape[0], df.shape[1], len(raw) / 1024, sep)
    logger.info("Columns: %s", ", ".join(df.columns))
    missing_cols = set(NUMERIC_COLS + CATEGORICAL_COLS + [TARGET]) - set(df.columns)
    if missing_cols:
        raise ValueError(f"Dataset is missing expected columns: {sorted(missing_cols)}")
    return df


# --------------------------------------------------------------------------- #
# 1.3 Data pre-processing
# --------------------------------------------------------------------------- #
@task(name="preprocess-data")
def preprocess(df: pd.DataFrame) -> dict:
    logger = get_run_logger()
    df = df.copy()
    report = {}

    # Summary statistics
    summary = df[NUMERIC_COLS].describe().T.round(2)
    report["summary_statistics"] = summary.reset_index(names="column").to_dict("records")
    logger.info("Summary statistics (numeric):\n%s", summary.to_string())
    for col in ["job", "education", TARGET]:
        logger.info("Value counts for %s:\n%s", col, df[col].value_counts().to_string())

    # Data types
    dtypes = {c: str(t) for c, t in df.dtypes.items()}
    report["data_types"] = dtypes
    logger.info("Data types: %s", json.dumps(dtypes))

    # Missing values: 'unknown' in job/education means missing
    for col in UNKNOWN_AS_MISSING_COLS:
        df[col] = df[col].replace("unknown", np.nan)
    report["unknown_kept_as_category"] = {
        c: int((df[c] == "unknown").sum()) for c in ["contact", "poutcome"]}
    logger.info("'unknown' kept as a category (not imputed): %s",
                report["unknown_kept_as_category"])
    rng = np.random.default_rng(RANDOM_SEED)
    for col in SIMULATED_MISSING_COLS:
        df[col] = df[col].astype("float64")
        mask = rng.random(len(df)) < SIMULATED_MISSING_RATE
        df.loc[mask, col] = np.nan
    missing_before = df.isna().sum()
    report["missing_before"] = missing_before[missing_before > 0].to_dict()
    logger.info("Missing values before imputation ('unknown' in job/education, "
                "%.0f%% simulated in %s):\n%s",
                SIMULATED_MISSING_RATE * 100, SIMULATED_MISSING_COLS,
                missing_before[missing_before > 0].to_string())

    # Impute: numeric -> median, categorical -> mode
    imputed = {}
    for col in NUMERIC_COLS:
        if df[col].isna().any():
            value = float(df[col].median())
            df[col] = df[col].fillna(value)
            imputed[col] = f"median={value:g}"
    for col in CATEGORICAL_COLS:
        if df[col].isna().any():
            value = df[col].mode().iloc[0]
            df[col] = df[col].fillna(value)
            imputed[col] = f"mode={value}"
    report["imputation"] = imputed
    report["missing_after"] = int(df.isna().sum().sum())
    logger.info("Imputation applied: %s", json.dumps(imputed))
    logger.info("Missing values after imputation: %d", report["missing_after"])

    # Normalize numeric columns to [0, 1]
    clean = df.copy()  # un-scaled copy for readable EDA charts
    scaler = MinMaxScaler()
    normalized = df.copy()
    normalized[NUMERIC_COLS] = scaler.fit_transform(df[NUMERIC_COLS])
    report["normalization"] = {
        "method": "MinMaxScaler",
        "before": df[NUMERIC_COLS].agg(["min", "max", "mean"]).round(2).to_dict(),
        "after": normalized[NUMERIC_COLS].agg(["min", "max", "mean"]).round(3).to_dict(),
    }
    logger.info("Normalized %s with MinMaxScaler; after scaling min=0, max=1",
                NUMERIC_COLS)

    create_table_artifact(
        key="missing-values",
        table=[{"column": c, "missing_before": int(v), "imputed_with": imputed.get(c, "")}
               for c, v in report["missing_before"].items()],
        description="Missing values found and how they were imputed",
    )
    return {"clean": clean, "normalized": normalized, "report": report}


# --------------------------------------------------------------------------- #
# 1.4 Exploratory data analysis
# --------------------------------------------------------------------------- #
@task(name="exploratory-data-analysis")
def eda(prep: dict) -> dict:
    logger = get_run_logger()
    df = prep["clean"].copy()
    y = (df[TARGET] == "yes").astype(int)
    report, charts, tables = {}, {}, {}
    sns.set_theme(style="whitegrid")

    logger.info("Subscription rate: %.2f%% (%d of %d) - classes are imbalanced",
                y.mean() * 100, y.sum(), len(y))

    # Correlation coefficients between numeric features (Pearson)
    corr = df[NUMERIC_COLS].corr(method="pearson").round(3)
    tables["correlation_matrix.csv"] = corr.to_csv()
    pairs = (corr.where(np.triu(np.ones(corr.shape, dtype=bool), k=1))
             .stack().sort_values(key=abs, ascending=False))
    report["top_numeric_correlations"] = {f"{a} ~ {b}": float(v)
                                          for (a, b), v in pairs.head(5).items()}
    logger.info("Top numeric correlations: %s",
                json.dumps(report["top_numeric_correlations"]))
    fig, ax = plt.subplots(figsize=(7, 6))
    sns.heatmap(corr, annot=True, fmt=".2f", cmap="coolwarm", center=0, ax=ax)
    ax.set_title("Pearson correlation - numeric features")
    _save_fig(fig, charts, "correlation_heatmap.png")

    # Numeric vs target (categorical): point-biserial r and ANOVA F
    num_vs_target = []
    for col in NUMERIC_COLS:
        r, p = stats.pointbiserialr(df[col], y)
        f, fp = stats.f_oneway(df.loc[y == 1, col], df.loc[y == 0, col])
        num_vs_target.append({"feature": col, "point_biserial_r": round(float(r), 4),
                              "anova_F": round(float(f), 2), "p_value": float(fp)})
    num_vs_target.sort(key=lambda d: abs(d["point_biserial_r"]), reverse=True)
    report["numeric_vs_target"] = num_vs_target
    logger.info("Numeric vs target (point-biserial): %s",
                ", ".join(f"{d['feature']}={d['point_biserial_r']}" for d in num_vs_target))

    # Categorical vs target: chi-square and Cramer's V
    cat_vs_target = []
    for col in CATEGORICAL_COLS:
        chi2, p, _, _ = stats.chi2_contingency(pd.crosstab(df[col], df[TARGET]))
        cat_vs_target.append({"feature": col, "chi2": round(float(chi2), 2),
                              "p_value": float(p),
                              "cramers_v": round(_cramers_v(df[col], df[TARGET]), 4)})
    cat_vs_target.sort(key=lambda d: d["cramers_v"], reverse=True)
    report["categorical_vs_target"] = cat_vs_target
    logger.info("Categorical vs target (Cramer's V): %s",
                ", ".join(f"{d['feature']}={d['cramers_v']}" for d in cat_vs_target))

    # Binning
    df["age_group"] = pd.cut(df["age"], bins=[17, 30, 45, 60, 120],
                             labels=["18-30", "31-45", "46-60", "60+"])
    df["balance_quartile"] = pd.qcut(df["balance"], q=4,
                                     labels=["Q1 (lowest)", "Q2", "Q3", "Q4 (highest)"],
                                     duplicates="drop")
    for col in ["age_group", "balance_quartile"]:
        rate = (y.groupby(df[col], observed=True).mean() * 100).round(2)
        report[f"subscription_rate_by_{col}"] = {str(k): float(v) for k, v in rate.items()}
        logger.info("Binning %s -> subscription rate %%: %s", col, rate.to_dict())

    # Encoding
    enc = df.drop(columns=[TARGET, "age_group", "balance_quartile"]).copy()
    for col in BINARY_COLS:
        enc[col] = (enc[col] == "yes").astype(int)
    enc["education"] = enc["education"].map(EDUCATION_ORDER).fillna(0).astype(int)
    one_hot_cols = [c for c in _categorical_columns(enc)]
    enc = pd.get_dummies(enc, columns=one_hot_cols, drop_first=False, dtype=int)
    report["encoding"] = {"binary (yes=1/no=0)": BINARY_COLS,
                          "ordinal": {"education": EDUCATION_ORDER},
                          "one_hot": one_hot_cols,
                          "encoded_feature_count": int(enc.shape[1])}
    logger.info("Encoding: binary=%s, ordinal=education, one-hot=%s -> %d features",
                BINARY_COLS, one_hot_cols, enc.shape[1])

    # Feature importance: Random Forest + mutual information
    rf = RandomForestClassifier(n_estimators=100, max_depth=10, n_jobs=-1,
                                random_state=RANDOM_SEED, class_weight="balanced")
    rf.fit(enc, y)
    rf_imp = pd.Series(rf.feature_importances_, index=enc.columns).sort_values(ascending=False)
    mi = pd.Series(mutual_info_classif(enc, y, random_state=RANDOM_SEED),
                   index=enc.columns).sort_values(ascending=False)
    top = rf_imp.head(15)
    report["feature_importance_rf_top15"] = {k: round(float(v), 4) for k, v in top.items()}
    report["mutual_information_top10"] = {k: round(float(v), 4) for k, v in mi.head(10).items()}
    logger.info("Top 10 features (Random Forest): %s",
                json.dumps({k: round(float(v), 4) for k, v in rf_imp.head(10).items()}))
    logger.info("Note: 'duration' is only known after the call ends, so it would leak "
                "the outcome in a real prediction model.")
    fig, ax = plt.subplots(figsize=(8, 6))
    top[::-1].plot.barh(ax=ax, color="#2b7bba")
    ax.set_title("Top 15 features - Random Forest importance")
    ax.set_xlabel("Importance")
    _save_fig(fig, charts, "feature_importance.png")

    # Univariate charts
    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    for ax, col in zip(axes, ["age", "balance", "duration"]):
        data = df[col].clip(upper=df[col].quantile(0.99))
        sns.histplot(data, bins=40, ax=ax, color="#2b7bba")
        ax.set_title(f"Distribution of {col} (clipped at 99th pct)")
    _save_fig(fig, charts, "univariate_numeric.png")

    fig, axes = plt.subplots(1, 3, figsize=(16, 4.5))
    sns.countplot(x=TARGET, data=df, ax=axes[0], color="#2b7bba")
    axes[0].set_title("Target: subscribed (y)")
    sns.countplot(y="job", data=df, order=df["job"].value_counts().index,
                  ax=axes[1], color="#2b7bba")
    axes[1].set_title("Customers by job")
    sns.countplot(x="marital", data=df, ax=axes[2], color="#2b7bba")
    axes[2].set_title("Customers by marital status")
    _save_fig(fig, charts, "univariate_categorical.png")

    # Bivariate charts
    fig, ax = plt.subplots(figsize=(6, 4.5))
    sns.boxplot(x=TARGET, y="duration", data=df, ax=ax, showfliers=False,
                hue=TARGET, palette="Set2", legend=False)
    ax.set_title("Call duration vs subscription")
    _save_fig(fig, charts, "bivariate_duration_vs_y.png")

    fig, axes = plt.subplots(1, 3, figsize=(17, 4.5))
    for ax, col in zip(axes, ["job", "age_group", "month"]):
        rate = (y.groupby(df[col], observed=True).mean() * 100).sort_values(ascending=False)
        rate.plot.bar(ax=ax, color="#e07b39")
        ax.set_title(f"Subscription rate (%) by {col}")
        ax.set_xlabel("")
        plt.setp(ax.get_xticklabels(), rotation=45, ha="right")
    _save_fig(fig, charts, "bivariate_subscription_rates.png")

    create_table_artifact(
        key="feature-importance",
        table=[{"feature": k, "rf_importance": v}
               for k, v in report["feature_importance_rf_top15"].items()],
        description="Top 15 features by Random Forest importance",
    )
    logger.info("EDA complete: %d charts generated", len(charts))
    return {"report": report, "charts": charts, "tables": tables,
            "encoded_shape": list(enc.shape)}


# --------------------------------------------------------------------------- #
# Save outputs (S3 or local folder)
# --------------------------------------------------------------------------- #
@task(name="save-outputs", retries=2, retry_delay_seconds=10)
def save_outputs(prep: dict, eda_result: dict, run_id: str, output_bucket: str,
                 output_dir: str) -> str:
    logger = get_run_logger()
    summary = {
        "run_id": run_id,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "rows": int(len(prep["clean"])),
        "preprocessing": prep["report"],
        "eda": eda_result["report"],
        "encoded_shape": eda_result["encoded_shape"],
    }
    # Small files go into a new folder per run (history of every scheduled run).
    run_files = {"summary.json": json.dumps(summary, indent=2, default=str).encode()}
    run_files.update({name: text.encode() for name, text in eda_result["tables"].items()})
    run_files.update({f"charts/{name}": png for name, png in eda_result["charts"].items()})
    # The large processed datasets (~5 MB each) are overwritten in latest/ so that
    # running every 2 minutes does not fill up the bucket.
    latest_files = {
        "cleaned.csv": prep["clean"].to_csv(index=False).encode(),
        "normalized.csv": prep["normalized"].to_csv(index=False).encode(),
    }
    targets = [(f"outputs/{run_id}", run_files), ("latest", latest_files)]

    if output_bucket:
        import boto3

        s3 = boto3.client("s3")
        for prefix, files in targets:
            for name, body in files.items():
                s3.put_object(Bucket=output_bucket, Key=f"{prefix}/{name}", Body=body)
        location = f"s3://{output_bucket}/outputs/{run_id}/"
    else:
        for prefix, files in targets:
            for name, body in files.items():
                path = os.path.join(output_dir, prefix, name)
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "wb") as fh:
                    fh.write(body)
        location = os.path.abspath(os.path.join(output_dir, "outputs", run_id))
    logger.info("Saved %d run files to %s and refreshed %d datasets in latest/",
                len(run_files), location, len(latest_files))
    return location


# --------------------------------------------------------------------------- #
# 1.5 DataOps flow
# --------------------------------------------------------------------------- #
@flow(name="bank-marketing-dataops", log_prints=True)
def bank_marketing_pipeline(
    data_source: str = os.getenv("DATA_SOURCE", "data/bank-full.csv"),
    output_bucket: str = os.getenv("OUTPUT_BUCKET", ""),
    output_dir: str = "results",
):
    logger = get_run_logger()
    run_id = datetime.now(timezone.utc).strftime("%Y-%m-%d_%H-%M-%S")
    logger.info("Pipeline run %s started | source=%s | output=%s", run_id, data_source,
                f"s3://{output_bucket}" if output_bucket else output_dir)

    df = ingest(data_source)
    prep = preprocess(df)
    eda_result = eda(prep)
    location = save_outputs(prep, eda_result, run_id, output_bucket, output_dir)

    rep, prep_rep = eda_result["report"], prep["report"]
    top5 = list(rep["feature_importance_rf_top15"].items())[:5]
    create_markdown_artifact(
        key="run-summary",
        markdown="\n".join([
            f"## Bank marketing pipeline - run {run_id}",
            f"- Rows processed: **{len(df):,}**",
            f"- Missing values before / after imputation: "
            f"**{sum(prep_rep['missing_before'].values()):,} / {prep_rep['missing_after']}**",
            f"- Encoded feature count: **{eda_result['encoded_shape'][1]}**",
            f"- Charts generated: **{len(eda_result['charts'])}**",
            f"- Outputs: `{location}`",
            "",
            "### Top 5 features (Random Forest)",
            *[f"{i}. {k}: {v}" for i, (k, v) in enumerate(top5, 1)],
        ]),
        description="Summary of this pipeline run",
    )
    logger.info("Pipeline run %s finished successfully", run_id)
    return location


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the pipeline once")
    parser.add_argument("--data-source", default=os.getenv("DATA_SOURCE", "data/bank-full.csv"))
    parser.add_argument("--output-bucket", default=os.getenv("OUTPUT_BUCKET", ""))
    parser.add_argument("--output-dir", default="results")
    args = parser.parse_args()
    bank_marketing_pipeline(args.data_source, args.output_bucket, args.output_dir)
