# bigdata_project: Voting blocs at Eurovision

ECE Big Data project (course adaltas/ece-bigdata-2026-fall). Members: Russo Raphael, Faugue Titouan.

**Question:** do "voting blocs" exist at Eurovision, i.e. pairs of countries that systematically give each other more points than the song deserves? Comparison of jury vs. televote since 2016.

**Data:** Eurovision votes and results, TidyTuesday week of 2022-05-17 (rfordatascience/tidytuesday, CC0 license): `eurovision-votes.csv` (2,190,402 bytes, 56,312 rows) and `eurovision.csv` (509,716 bytes, 2,005 rows), i.e. 2.7 MB.

## Pipeline (Onyxia: Kubernetes, S3, Spark, Iceberg/Polaris, Trino, DuckDB)

| Layer | Tool | Code | Result |
|---|---|---|---|
| Bronze | Kubernetes Job (aws-cli) | `k8s/job-ingest-bronze.yaml` | Raw CSVs on S3, `bronze/eurovision_*/ingest_date=YYYY-MM-DD/`, md5 verified |
| Silver | Spark 4.1.1 → Iceberg via Polaris | `src/silver/silver_eurovision.py` | `silver.votes` (54,780), `results` (1,964), `quarantine` (1,573), `quality_report` |
| Gold | Trino 480 (CTAS) | `src/gold/gold_eurovision.py`, `k8s/trino/` | Star schema, `pair_affinity`, `top_blocs`, `jury_vs_televote` |
| Verification | DuckDB on bronze | `src/verification/verify_final_points.sh` | 1,066 / 1,083 finalists matched to the exact point, identical to gold |

## Run

1. Bronze: `bash src/ingestion/create_s3_secret.sh`, then `kubectl apply -f k8s/configmap-eurovision-source.yaml -f k8s/job-ingest-bronze.yaml`.
2. Silver: `spark-submit --master 'local[1]' --driver-memory 512m --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0 --conf spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem src/silver/silver_eurovision.py` (`--dry-run` to test without writing).
3. Gold: Trino deployed with `helm upgrade --install trino ./k8s/trino` (lab 10-1), then `pip install trino && python src/gold/gold_eurovision.py`.
4. Verification: `bash src/verification/verify_final_points.sh`.

## Results

The strongest blocs are reciprocal and geographic: Cyprus → Greece (+8.1 points above expected over 33 editions, 30 times 12 points), Moldova → Romania (+8.07), Greece → Cyprus (+7.93), Romania → Moldova (+7.72), North Macedonia → Albania (+7.40). The top 20 strongest pairs are all reciprocal.

Since 2016, the public (televote) forms more blocs than the juries. Details: `lakehouse.gold.top_blocs` and `jury_vs_televote`.

## Data quality

1,530 self-votes and 2 conflicting duplicates (Belarus → Russia 2019) were quarantined, 41 rows from 2020 (cancelled contest) were discarded, 4,634 country names were corrected, and 37 "nul point" entries were imputed to 0. The 17 remaining discrepancies between votes and official totals are all in 2022 (votes of six juries replaced by the EBU): documented, not corrected.

## Evidence (`evidence/`)

01–02 bronze · 04, 04b, 04c, 05 silver · 06–07 gold · 08a–08b DuckDB verification vs gold.
