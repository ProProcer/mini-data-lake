# Mini Data Ocean — Quantitative Benchmarks Report

Generated: `2026-11-28T01:31:32.457869+00:00`

## 1. Query & Storage Optimization (Iceberg Partition Pruning & `rewrite_data_files`)
| Metric | Before Compaction | After Compaction | Delta |
|---|---:|---:|---:|
| Data Files (`clickstream_bench`) | 368 | 92 | **75.0% fewer files** |
| Full Scan Median Latency (ms) | 596.76 ms | 233.31 ms | — |
| 7-Day Partition-Pruned Latency (ms) | 175.76 ms | 144.48 ms | — |
| Full Scan Physical Input Bytes | 14,128,504 B | 4,222,158 B | — |
| 7-Day Pruned Physical Input Bytes | 1,070,586 B | 315,503 B | **92.42% bytes pruned** |

## 2. Pipeline Resilience (5% Malformed Injection + Unplanned Schema Evolution)
- Malformed Clickstream Events Injected: **1500** (`5.0%`)
- Malformed Clickstream Captured in DLQ: **1500** (**100.0% capture**, **0 job crashes**)
- Total DLQ Events by Dataset: `{'clickstream_events': 1500, 'ecommerce_orders': 301, 'fintech_loyalty': 274}`
- Mid-Stream Schema Evolution (`device_os_version`): **11,400** evolved rows, **17,100** historical rows seamlessly preserved as `NULL`
- Downstream `gold.customer_360` Rows Intact: **2,000**

## 3. Zero-Leakage Verification (Point-in-Time ML Features)
- Total User-Snapshot Feature Rows: **14,000**
- Temporal Leakage Violations (`max_feature_event_ts > label_ts`): **0**
- LightGBM 14-Day Retention Baseline: ROC-AUC = **0.7442**, PR-AUC = **0.5281**

## 4. End-to-End Business Impact (Naive vs. Causal DiD & DoWhy PSM)
- True DGP Causal Lift: **+$18.00**
- Naive Correlation Estimate (Selection-Biased): **+$36.94** (overstates lift by **+$19.98**)
- Difference-in-Differences OLS Estimate: **+$16.96** (95% CI: `[12.6458, 21.2656]`)
- DoWhy Propensity Score Matching (ATT): **+$23.10**
- Pre-Period Parallel Trends p-value: **0.4382** (Supported: `True`)
