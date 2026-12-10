"""
Silver Eurovision : bronze (CSV sur S3) -> silver (tables Iceberg enregistrées dans Polaris).

Basé sur les labs du cours :
  - 07.sparksql-and-dataframes/lab-pyspark-silver.md (SparkSession S3A, typage, dédoublonnage par fenêtre)
  - 09.polaris/lab-2.md (catalogue REST Polaris, principal dev, HadoopFileIO, writeTo().createOrReplace())

Tables produites dans polaris.silver :
  - countries       : correspondance nom source -> nom canonique du pays
  - votes           : votes nettoyés (1 ligne = 1 pays votant -> 1 pays recevant, par manche et type de vote)
  - results         : résultats officiels nettoyés (1 ligne = 1 participant x 1 manche)
  - quarantine      : lignes écartées, avec le motif et la ligne brute
  - quality_report  : nombre de lignes touchées par chaque règle

Usage (depuis la racine du repo, voir README) :
  spark-submit --master 'local[*]' \
    --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0 \
    --conf spark.hadoop.fs.s3.impl=org.apache.hadoop.fs.s3a.S3AFileSystem \
    src/silver/silver_eurovision.py [--dry-run]

--dry-run : lit le bronze et applique toutes les règles, affiche les comptages, mais n'écrit rien.
"""
import argparse
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0"
CATALOG = "polaris"  # identifiant du catalogue dans Spark (comme dans le lab 09)
NAMESPACE = f"{CATALOG}.silver"

# Noms de pays incohérents dans les votes -> nom utilisé par le fichier des résultats.
# Serbia & Montenegro (2004-2006) reste un pays distinct de Serbia : ce n'est pas le même État.
COUNTRY_FIXES = {
    "The Netherlands": "Netherlands",
    "F.Y.R. Macedonia": "North Macedonia",
    "Macedonia": "North Macedonia",
}

# Libellés de manche -> code commun aux deux fichiers
VOTES_STAGES = {"f": "F", "sf": "SF", "sf1": "SF1", "sf2": "SF2"}
RESULTS_STAGES = {
    "final": "F",
    "grand-final": "F",
    "semi-final": "SF",
    "first-semi-final": "SF1",
    "second-semi-final": "SF2",
}
VOTE_TYPES = {"J": "jury", "T": "televote"}
ALLOWED_POINTS = [0, 1, 2, 3, 4, 5, 6, 7, 8, 10, 12]

# Schémas explicites : tout en texte, le typage est fait ensuite avec try_cast
# pour envoyer les valeurs invalides en quarantaine au lieu de faire échouer le job.
VOTES_COLUMNS = ["year", "semi_final", "edition", "jury_or_televoting",
                 "from_country", "to_country", "points", "duplicate"]
RESULTS_COLUMNS = ["event", "host_city", "year", "host_country", "event_url", "section",
                   "artist", "song", "artist_url", "image_url", "artist_country",
                   "country_emoji", "running_order", "total_points", "rank",
                   "rank_ordinal", "qualified", "winner"]


def build_spark(write_enabled, bronze_base):
    builder = SparkSession.builder.appName("silver-eurovision").master("local[*]")

    if bronze_base.startswith("s3a://") or write_enabled:
        # Accès S3, identique aux labs 07 et 09
        builder = (
            builder
            .config("spark.hadoop.fs.s3a.endpoint", f"https://{os.environ['AWS_S3_ENDPOINT']}")
            .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
            .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
            .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
            .config("spark.hadoop.fs.s3a.endpoint.region", os.environ.get("AWS_REGION", "us-east-1"))
            .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                    "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider")
            .config("spark.hadoop.fs.s3a.path.style.access", "true")
            .config("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        )

    if write_enabled:
        # Catalogue Polaris (REST), principal dev, identique au lab 09
        builder = (
            builder
            .config("spark.jars.packages", ICEBERG_PACKAGE)
            .config("spark.sql.extensions",
                    "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
            .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
            .config(f"spark.sql.catalog.{CATALOG}.type", "rest")
            .config(f"spark.sql.catalog.{CATALOG}.uri", f"{os.environ['POLARIS_URI']}/api/catalog")
            .config(f"spark.sql.catalog.{CATALOG}.warehouse", os.environ["POLARIS_CATALOG"])
            .config(f"spark.sql.catalog.{CATALOG}.credential", os.environ["POLARIS_DEV_CREDENTIAL"])
            .config(f"spark.sql.catalog.{CATALOG}.scope", "PRINCIPAL_ROLE:ALL")
            .config(f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.hadoop.HadoopFileIO")
        )

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def read_latest_bronze(spark, path, columns):
    """Lit un dossier du bronze et ne garde que la dernière ingestion (ingest_date=...)."""
    schema = StructType([StructField(c, StringType(), True) for c in columns])
    df = spark.read.csv(path, header=True, schema=schema, nullValue="NA")
    latest = df.agg(F.max("ingest_date")).first()[0]
    print(f"{path} : dernière ingestion = {latest}")
    return df.filter(F.col("ingest_date") == F.lit(latest))


def map_values(column, mapping):
    """Remplace les valeurs d'une colonne selon un dictionnaire, NULL si la valeur est inconnue."""
    expr = F.create_map([F.lit(x) for kv in mapping.items() for x in kv])
    return expr[F.col(column)]


def canonical_country(column):
    return F.coalesce(map_values(column, COUNTRY_FIXES), F.trim(F.col(column)))


def first_failed_rule(rules):
    """Renvoie le motif de la première règle non respectée, NULL si la ligne est valide."""
    expr = F.lit(None).cast("string")
    for reason, condition in reversed(rules):
        expr = F.when(condition, F.lit(reason)).otherwise(expr)
    return expr


def to_quarantine(df, source, raw_columns):
    return df.select(
        F.lit(source).alias("source"),
        F.col("reason"),
        F.expr("try_cast(year AS INT)").alias("year"),
        F.to_json(F.struct(*raw_columns)).alias("raw_row"),
        F.col("ingest_date"),
    )


def build_votes(bronze):
    typed = bronze.select(
        "*",
        F.expr("try_cast(year AS INT)").alias("year_int"),
        map_values("semi_final", VOTES_STAGES).alias("stage"),
        map_values("jury_or_televoting", VOTE_TYPES).alias("vote_type"),
        canonical_country("from_country").alias("from_country_clean"),
        canonical_country("to_country").alias("to_country_clean"),
        F.expr("try_cast(points AS INT)").alias("points_int"),
    )

    checked = typed.withColumn("reason", first_failed_rule([
        ("annee_invalide", F.col("year_int").isNull()),
        ("manche_inconnue", F.col("stage").isNull()),
        ("type_vote_inconnu", F.col("vote_type").isNull()),
        ("pays_manquant", F.col("from_country_clean").isNull() | F.col("to_country_clean").isNull()),
        ("points_invalides", ~F.col("points_int").isin(ALLOWED_POINTS) | F.col("points_int").isNull()),
        ("auto_vote", F.col("from_country_clean") == F.col("to_country_clean")),
    ]))

    valid = checked.filter(F.col("reason").isNull())

    # Dédoublonnage par fenêtre, comme dans le lab 07 : une seule ligne par clé naturelle.
    # En cas de conflit (2019, Belarus -> Russia : 0 et 1 point en jury, 0 et 12 en télévote),
    # on garde la ligne qui porte des points, l'autre part en quarantaine.
    key = ["year_int", "stage", "vote_type", "from_country_clean", "to_country_clean"]
    w = Window.partitionBy(*key).orderBy(F.col("points_int").desc())
    ranked = valid.withColumn("rn", F.row_number().over(w))

    duplicates = ranked.filter(F.col("rn") > 1).withColumn("reason", F.lit("doublon_conflictuel"))
    rejected = checked.filter(F.col("reason").isNotNull()).unionByName(duplicates.drop("rn"))

    votes = ranked.filter(F.col("rn") == 1).select(
        F.col("year_int").alias("year"),
        "stage",
        "vote_type",
        F.col("from_country_clean").alias("from_country"),
        F.col("to_country_clean").alias("to_country"),
        F.col("points_int").alias("points"),
        "ingest_date",
    )
    return votes, to_quarantine(rejected, "votes", VOTES_COLUMNS)


def build_results(bronze):
    typed = bronze.select(
        "*",
        F.expr("try_cast(year AS INT)").alias("year_int"),
        map_values("section", RESULTS_STAGES).alias("stage"),
        canonical_country("artist_country").alias("country"),
        F.expr("try_cast(total_points AS INT)").alias("points_int"),
    )

    checked = typed.withColumn("reason", first_failed_rule([
        ("annee_invalide", F.col("year_int").isNull()),
        ("manche_inconnue", F.col("stage").isNull()),
        ("pays_manquant", F.col("country").isNull()),
        # 2020 : concours annulé (COVID), aucune note ni classement
        ("concours_annule_2020", F.col("year_int") == 2020),
    ]))

    valid = checked.filter(F.col("reason").isNull())

    # 1956 : 2 chansons par pays, d'où la chanson dans la clé
    key = ["year_int", "stage", "country", "song"]
    w = Window.partitionBy(*key).orderBy(F.col("running_order").asc_nulls_last())
    ranked = valid.withColumn("rn", F.row_number().over(w))
    duplicates = ranked.filter(F.col("rn") > 1).withColumn("reason", F.lit("doublon"))
    rejected = checked.filter(F.col("reason").isNotNull()).unionByName(duplicates.drop("rn"))

    # total_points vide = "nul point" (ex. Norvège 1978), sauf en 1956 où les points n'ont pas été publiés
    points_missing = F.col("points_int").isNull()
    results = ranked.filter(F.col("rn") == 1).select(
        F.col("year_int").alias("year"),
        "stage",
        "country",
        F.trim("artist").alias("artist"),
        F.trim("song").alias("song"),
        F.trim("host_city").alias("host_city"),
        canonical_country("host_country").alias("host_country"),
        F.expr("try_cast(running_order AS INT)").alias("running_order"),
        F.when(points_missing & (F.col("year_int") != 1956), F.lit(0))
         .otherwise(F.col("points_int")).alias("total_points"),
        (points_missing & (F.col("year_int") != 1956)).alias("points_imputed_zero"),
        F.expr("try_cast(rank AS INT)").alias("rank"),
        (F.upper("qualified") == "TRUE").alias("qualified"),
        (F.upper("winner") == "TRUE").alias("stage_winner"),
        ((F.upper("winner") == "TRUE") & (F.col("stage") == "F")).alias("contest_winner"),
        "ingest_date",
    )
    return results, to_quarantine(rejected, "results", RESULTS_COLUMNS)


def build_countries(votes_bronze, results_bronze):
    names = (
        votes_bronze.select(F.col("from_country").alias("source_name"))
        .union(votes_bronze.select("to_country"))
        .union(results_bronze.select("artist_country"))
        .union(results_bronze.select("host_country"))
        .filter(F.col("source_name").isNotNull())
        .distinct()
    )
    return names.select(
        "source_name",
        canonical_country("source_name").alias("country"),
        (canonical_country("source_name") != F.col("source_name")).alias("is_renamed"),
    )


def build_quality_report(spark, votes_bronze, results_bronze, votes, results, quarantine):
    rows = [
        ("votes", "lignes_bronze", votes_bronze.count()),
        ("votes", "lignes_silver", votes.count()),
        ("results", "lignes_bronze", results_bronze.count()),
        ("results", "lignes_silver", results.count()),
        ("results", "points_imputes_zero", results.filter("points_imputed_zero").count()),
    ]
    for r in quarantine.groupBy("source", "reason").count().collect():
        rows.append((r["source"], f"quarantaine_{r['reason']}", r["count"]))
    renamed = (
        votes_bronze.filter(F.col("from_country").isin(list(COUNTRY_FIXES))).count()
        + votes_bronze.filter(F.col("to_country").isin(list(COUNTRY_FIXES))).count()
    )
    rows.append(("votes", "noms_pays_corriges", renamed))
    return spark.createDataFrame(rows, "source string, rule string, row_count long")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="n'écrit rien, affiche les comptages")
    args = parser.parse_args()

    bucket = os.environ.get("LAB_BUCKET_NAME") or os.environ["KUBERNETES_NAMESPACE"]
    bronze_base = os.environ.get("BRONZE_BASE", f"s3a://{bucket}/bronze")
    spark = build_spark(write_enabled=not args.dry_run, bronze_base=bronze_base)

    votes_bronze = read_latest_bronze(spark, f"{bronze_base}/eurovision_votes/", VOTES_COLUMNS).cache()
    results_bronze = read_latest_bronze(spark, f"{bronze_base}/eurovision_results/", RESULTS_COLUMNS).cache()

    votes, votes_q = build_votes(votes_bronze)
    results, results_q = build_results(results_bronze)
    quarantine = votes_q.unionByName(results_q)
    countries = build_countries(votes_bronze, results_bronze)
    report = build_quality_report(spark, votes_bronze, results_bronze, votes, results, quarantine)

    # Contrôles : aucune ligne perdue ni créée (bronze = silver + quarantaine)
    assert votes_bronze.count() == votes.count() + votes_q.count(), "votes : lignes perdues"
    assert results_bronze.count() == results.count() + results_q.count(), "results : lignes perdues"
    key_votes = ["year", "stage", "vote_type", "from_country", "to_country"]
    assert votes.groupBy(*key_votes).count().filter("count > 1").count() == 0, "votes : doublons"

    print("\n=== Rapport qualité ===")
    report.orderBy("source", "rule").show(50, truncate=False)
    votes.show(5, truncate=False)
    results.show(5, truncate=False)

    if args.dry_run:
        print("--dry-run : rien n'a été écrit.")
        spark.stop()
        return

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {NAMESPACE}")
    tables = {
        "countries": countries,
        "votes": votes,
        "results": results,
        "quarantine": quarantine,
        "quality_report": report,
    }
    for name, df in tables.items():
        expected = df.count()
        df.writeTo(f"{NAMESPACE}.{name}").createOrReplace()
        written = spark.table(f"{NAMESPACE}.{name}").count()
        assert written == expected, f"{name} : {written} lignes écrites au lieu de {expected}"
        print(f"{NAMESPACE}.{name} : {written} lignes écrites")

    spark.sql(f"SHOW TABLES IN {NAMESPACE}").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
