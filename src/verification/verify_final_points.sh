#!/usr/bin/env bash
# Vérification indépendante (lab 04.sql-analytics/lab-duckdb.md) :
# DuckDB relit les CSV BRUTS du bronze sur S3, sans passer par Spark, Polaris ni Trino,
# recalcule les points de chaque finaliste à partir des votes et les compare au total officiel.
# Les chiffres obtenus doivent être identiques à ceux de lakehouse.gold.final_points_check dans Trino.
# Usage : bash src/verification/verify_final_points.sh   (BRONZE peut être surchargé pour un test local)
set -euo pipefail
BRONZE="${BRONZE:-s3://$KUBERNETES_NAMESPACE/bronze}"

duckdb -c "
CREATE TEMP VIEW votes_raw AS
  SELECT * FROM read_csv('$BRONZE/eurovision_votes/*/*.csv', header = true, all_varchar = true, hive_partitioning = true);
CREATE TEMP VIEW results_raw AS
  SELECT * FROM read_csv('$BRONZE/eurovision_results/*/*.csv', header = true, all_varchar = true, hive_partitioning = true);

-- Dernière ingestion seulement, comme le silver
CREATE TEMP VIEW votes AS
  SELECT * FROM votes_raw WHERE ingest_date = (SELECT max(ingest_date) FROM votes_raw);
CREATE TEMP VIEW results AS
  SELECT * FROM results_raw WHERE ingest_date = (SELECT max(ingest_date) FROM results_raw);

CREATE TEMP VIEW points_from_votes AS
  SELECT CAST(year AS INTEGER) AS year,
         CASE to_country WHEN 'The Netherlands' THEN 'Netherlands'
                         WHEN 'F.Y.R. Macedonia' THEN 'North Macedonia'
                         WHEN 'Macedonia' THEN 'North Macedonia'
                         ELSE to_country END AS country,
         sum(CAST(points AS INTEGER)) AS points_from_votes
  FROM votes WHERE semi_final = 'f'
  GROUP BY ALL;

CREATE TEMP VIEW finalists AS
  SELECT CAST(r.year AS INTEGER) AS year, r.artist_country AS country, r.winner,
         CASE WHEN r.total_points = 'NA' THEN 0 ELSE CAST(r.total_points AS INTEGER) END AS official_points,
         coalesce(p.points_from_votes, 0) AS points_from_votes
  FROM results AS r
  LEFT JOIN points_from_votes AS p ON p.year = CAST(r.year AS INTEGER) AND p.country = r.artist_country
  WHERE r.section IN ('final', 'grand-final') AND CAST(r.year AS INTEGER) >= 1975 AND r.year <> '2020';

SELECT count(*) AS finalistes,
       count(*) FILTER (WHERE points_from_votes = official_points) AS egaux,
       count(*) FILTER (WHERE points_from_votes <> official_points) AS differents
FROM finalists;

SELECT year, country AS vainqueur, official_points AS points_officiels, points_from_votes AS points_recalcules
FROM finalists WHERE winner = 'TRUE' AND year >= 2010 ORDER BY year;

SELECT year, country, official_points, points_from_votes, points_from_votes - official_points AS difference
FROM finalists WHERE points_from_votes <> official_points ORDER BY abs(points_from_votes - official_points) DESC LIMIT 5;
"
