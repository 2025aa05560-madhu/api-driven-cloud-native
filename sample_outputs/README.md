# Sample outputs

Outputs of one scheduled pipeline run (run id `2026-12-06_08-31-26`, 14:01 IST), copied from
`results/outputs/`. The `results/` folder itself is not committed because a new folder is
created every 2 minutes.

| File | Content |
|---|---|
| `summary.json` | Full preprocessing and EDA report of the run |
| `correlation_matrix.csv` | Pearson correlations between the 7 numeric features |
| `charts/correlation_heatmap.png` | Correlation heatmap |
| `charts/feature_importance.png` | Top 15 features by Random Forest importance |
| `charts/univariate_numeric.png` | Distributions of age, balance and duration |
| `charts/univariate_categorical.png` | Counts of the target, job and marital status |
| `charts/bivariate_duration_vs_y.png` | Call duration for subscribers vs non-subscribers |
| `charts/bivariate_subscription_rates.png` | Subscription rate by job, age group and month |

## Key results of this run

- Rows processed: 45,211; encoded features: 44
- Missing values before imputation: age 2,247, job 288, education 1,857, balance 2,277,
  campaign 2,273; after imputation: 0
- Subscription rate by age group: 18-30 16.5%, 31-45 10.0%, 46-60 9.8%, 60+ 42.0%
- Subscription rate by balance quartile: 7.4%, 11.1%, 12.6%, 15.9% (lowest to highest)
- Strongest categorical links to `y` (Cramér's V): poutcome 0.31, month 0.26, contact 0.15
- Top features: duration, poutcome_success, contact_unknown, housing, pdays, age

## Schedule log

The deployment `bank-pipeline-local-every-2-min` completed 24 runs between 13:13 and 14:01 IST
on 6 December 2026, about every 2 minutes. Run ids (UTC):

- 2026-12-06_07-43-35
- 2026-12-06_07-46-18
- 2026-12-06_07-48-17
- 2026-12-06_07-50-17
- 2026-12-06_07-52-18
- 2026-12-06_07-54-19
- 2026-12-06_07-56-19
- 2026-12-06_07-58-21
- 2026-12-06_08-01-34
- 2026-12-06_08-03-26
- 2026-12-06_08-05-29
- 2026-12-06_08-07-29
- 2026-12-06_08-09-33
- 2026-12-06_08-11-34
- 2026-12-06_08-13-27
- 2026-12-06_08-15-25
- 2026-12-06_08-17-24
- 2026-12-06_08-19-32
- 2026-12-06_08-21-27
- 2026-12-06_08-23-31
- 2026-12-06_08-25-27
- 2026-12-06_08-27-26
- 2026-12-06_08-29-31
- 2026-12-06_08-31-26
