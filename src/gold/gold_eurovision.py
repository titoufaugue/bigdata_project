"""
Gold Eurovision : silver (Iceberg dans Polaris) -> gold (tables Iceberg créées par Trino en CTAS).

Basé sur les labs du cours :
  - 10.trino/lab-2-trino-gold.md (client Python trino, helper sql(), CTAS dans lakehouse.gold, validation par assert)
  - 10.trino/lab-3-trino-star-schema.md (schéma en étoile : dimensions avec clés de substitution, table de faits)

Schéma en étoile (grain de fact_vote = 1 vote d'un pays pour un autre, dans une manche, jury ou télévote) :
  - dim_country, dim_edition, dim_stage, fact_vote
Tables de réponse à la question « existe-t-il des blocs de vote ? » :
  - pair_affinity       : pour chaque paire (votant -> recevant) et type de vote, écart moyen entre les points
                          donnés et les points moyens reçus par le pays cette année-là (« excès »)
  - top_blocs           : les 20 paires à l'excès le plus fort (au moins 10 éditions), avec la réciprocité
  - jury_vs_televote    : depuis 2016, excès en jury et en télévote pour chaque paire
  - final_points_check  : points de finale recalculés à partir des votes vs total officiel

Usage (depuis la racine du repo) :
  pip install trino
  python src/gold/gold_eurovision.py
"""
import os

CATALOG = "lakehouse"
S = f"{CATALOG}.silver"
G = f"{CATALOG}.gold"

STATEMENTS = [
    ("schéma gold", f"CREATE SCHEMA IF NOT EXISTS {G}"),

    # ---------- Dimensions ----------
    ("dim_country", f"""
        CREATE OR REPLACE TABLE {G}.dim_country AS
        SELECT row_number() OVER (ORDER BY country) AS country_key, country
        FROM (SELECT DISTINCT country FROM {S}.countries)
    """),
    ("dim_edition", f"""
        CREATE OR REPLACE TABLE {G}.dim_edition AS
        SELECT DISTINCT
            year            AS edition_key,
            year,
            host_city,
            host_country,
            year >= 2016    AS has_separate_televote
        FROM {S}.results
    """),
    ("dim_stage", f"""
        CREATE OR REPLACE TABLE {G}.dim_stage AS
        SELECT CAST(stage AS varchar) AS stage, CAST(stage_label AS varchar) AS stage_label, stage_order
        FROM (VALUES
            ('F',   'Finale',               1),
            ('SF',  'Demi-finale unique',   2),
            ('SF1', 'Première demi-finale', 3),
            ('SF2', 'Seconde demi-finale',  4)
        ) AS t(stage, stage_label, stage_order)
    """),

    # ---------- Table de faits ----------
    # LEFT JOIN comme dans le lab 10-3 : un vote sans pays trouvé garde une clé NULL au lieu de disparaître
    ("fact_vote", f"""
        CREATE OR REPLACE TABLE {G}.fact_vote AS
        SELECT
            v.year              AS edition_key,
            v.stage,
            v.vote_type,
            fc.country_key      AS from_country_key,
            tc.country_key      AS to_country_key,
            v.points
        FROM {S}.votes AS v
        LEFT JOIN {G}.dim_country AS fc ON fc.country = v.from_country
        LEFT JOIN {G}.dim_country AS tc ON tc.country = v.to_country
    """),

    # ---------- Tables de réponse ----------
    # Points « attendus » = moyenne des points reçus par le pays dans la même édition, manche et type de vote.
    # Excès = points donnés - points attendus. Un excès moyen élevé et répété = affinité (bloc) entre deux pays.
    ("pair_affinity", f"""
        CREATE OR REPLACE TABLE {G}.pair_affinity AS
        WITH received AS (
            SELECT edition_key, stage, vote_type, to_country_key, avg(points) AS expected_points
            FROM {G}.fact_vote
            GROUP BY edition_key, stage, vote_type, to_country_key
        )
        SELECT
            f.vote_type,
            fc.country                                      AS from_country,
            tc.country                                      AS to_country,
            count(*)                                        AS n_votes,
            count(DISTINCT f.edition_key)                   AS n_editions,
            round(avg(f.points), 2)                         AS avg_points,
            round(avg(r.expected_points), 2)                AS avg_expected,
            round(avg(f.points - r.expected_points), 2)     AS avg_excess,
            sum(CASE WHEN f.points = 12 THEN 1 ELSE 0 END)  AS nb_douze_points
        FROM {G}.fact_vote AS f
        JOIN received AS r
          ON r.edition_key = f.edition_key AND r.stage = f.stage
         AND r.vote_type = f.vote_type AND r.to_country_key = f.to_country_key
        JOIN {G}.dim_country AS fc ON fc.country_key = f.from_country_key
        JOIN {G}.dim_country AS tc ON tc.country_key = f.to_country_key
        GROUP BY f.vote_type, fc.country, tc.country
    """),
    # Avant 2016, jury et public sont fusionnés dans un seul vote (étiqueté jury dans les données) :
    # on mesure les blocs sur ce vote historique, avec au moins 10 éditions en commun.
    ("top_blocs", f"""
        CREATE OR REPLACE TABLE {G}.top_blocs AS
        SELECT *
        FROM (
            SELECT
                rank() OVER (ORDER BY a.avg_excess DESC)    AS bloc_rank,
                a.from_country,
                a.to_country,
                a.n_editions,
                a.avg_points,
                a.avg_expected,
                a.avg_excess,
                a.nb_douze_points,
                b.avg_excess                                AS reverse_avg_excess,
                coalesce(b.avg_excess > 1, false)           AS is_reciprocal
            FROM {G}.pair_affinity AS a
            LEFT JOIN {G}.pair_affinity AS b
              ON b.vote_type = a.vote_type
             AND b.from_country = a.to_country AND b.to_country = a.from_country
            WHERE a.vote_type = 'jury' AND a.n_editions >= 10
        ) AS ranked
        WHERE bloc_rank <= 20
    """),
    ("jury_vs_televote", f"""
        CREATE OR REPLACE TABLE {G}.jury_vs_televote AS
        WITH received AS (
            SELECT edition_key, stage, vote_type, to_country_key, avg(points) AS expected_points
            FROM {G}.fact_vote
            WHERE edition_key >= 2016
            GROUP BY edition_key, stage, vote_type, to_country_key
        ),
        excess AS (
            SELECT f.vote_type, f.from_country_key, f.to_country_key,
                   count(*) AS n_votes,
                   avg(f.points - r.expected_points) AS avg_excess
            FROM {G}.fact_vote AS f
            JOIN received AS r
              ON r.edition_key = f.edition_key AND r.stage = f.stage
             AND r.vote_type = f.vote_type AND r.to_country_key = f.to_country_key
            WHERE f.edition_key >= 2016
            GROUP BY f.vote_type, f.from_country_key, f.to_country_key
        )
        SELECT
            fc.country                                  AS from_country,
            tc.country                                  AS to_country,
            j.n_votes,
            round(j.avg_excess, 2)                      AS excess_jury,
            round(t.avg_excess, 2)                      AS excess_televote,
            round(t.avg_excess - j.avg_excess, 2)       AS televote_minus_jury
        FROM excess AS j
        JOIN excess AS t
          ON t.from_country_key = j.from_country_key AND t.to_country_key = j.to_country_key
        JOIN {G}.dim_country AS fc ON fc.country_key = j.from_country_key
        JOIN {G}.dim_country AS tc ON tc.country_key = j.to_country_key
        WHERE j.vote_type = 'jury' AND t.vote_type = 'televote'
    """),
    ("final_points_check", f"""
        CREATE OR REPLACE TABLE {G}.final_points_check AS
        WITH from_votes AS (
            SELECT f.edition_key, c.country, sum(f.points) AS points_from_votes
            FROM {G}.fact_vote AS f
            JOIN {G}.dim_country AS c ON c.country_key = f.to_country_key
            WHERE f.stage = 'F'
            GROUP BY f.edition_key, c.country
        )
        SELECT
            r.year,
            r.country,
            r.total_points                              AS official_points,
            coalesce(v.points_from_votes, 0)            AS points_from_votes,
            coalesce(v.points_from_votes, 0) - r.total_points AS difference,
            coalesce(v.points_from_votes, 0) = r.total_points AS is_equal
        FROM {S}.results AS r
        LEFT JOIN from_votes AS v ON v.edition_key = r.year AND v.country = r.country
        WHERE r.stage = 'F' AND r.year >= 1975
    """),
]


def scalar(sql, statement):
    return sql(statement)[0][0]


def validate(sql):
    """Contrôles inspirés de la validation des labs 10-2 et 10-3."""
    checks = {}
    checks["votes silver"] = scalar(sql, f"SELECT count(*) FROM {S}.votes")
    checks["votes fact"] = scalar(sql, f"SELECT count(*) FROM {G}.fact_vote")
    checks["points silver"] = scalar(sql, f"SELECT sum(points) FROM {S}.votes")
    checks["points fact"] = scalar(sql, f"SELECT sum(points) FROM {G}.fact_vote")
    checks["clés pays manquantes"] = scalar(sql, f"""
        SELECT count(*) FROM {G}.fact_vote
        WHERE from_country_key IS NULL OR to_country_key IS NULL""")
    checks["éditions sans dimension"] = scalar(sql, f"""
        SELECT count(*) FROM {G}.fact_vote AS f
        LEFT JOIN {G}.dim_edition AS e ON e.edition_key = f.edition_key
        WHERE e.edition_key IS NULL""")
    checks["années en double dans dim_edition"] = scalar(sql, f"""
        SELECT count(*) - count(DISTINCT edition_key) FROM {G}.dim_edition""")
    checks["finalistes vérifiés"] = scalar(sql, f"SELECT count(*) FROM {G}.final_points_check")
    checks["finalistes égaux"] = scalar(sql, f"""
        SELECT count(*) FROM {G}.final_points_check WHERE is_equal""")

    for name, value in checks.items():
        print(f"  {name:38s} {value}")

    assert checks["votes silver"] == checks["votes fact"], "votes perdus ou dupliqués"
    assert checks["points silver"] == checks["points fact"], "points perdus ou dupliqués"
    assert checks["clés pays manquantes"] == 0, "pays sans clé dans dim_country"
    assert checks["éditions sans dimension"] == 0, "édition absente de dim_edition"
    assert checks["années en double dans dim_edition"] == 0, "plusieurs hôtes pour une même année"


def main():
    import trino

    conn = trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST", "trino"),
        port=int(os.environ.get("TRINO_PORT", "8080")),
        user=os.environ.get("TRINO_USER", os.environ.get("KUBERNETES_NAMESPACE", "user")),
        http_scheme="http",
        catalog=CATALOG,
    )

    def sql(statement):
        cur = conn.cursor()
        cur.execute(statement)
        return cur.fetchall()  # la requête n'est terminée qu'une fois les résultats lus (lab 10-2)

    for name, statement in STATEMENTS:
        result = sql(statement)
        print(f"{name} : {result[0][0] if result and result[0] else 'ok'}")

    print("\n=== Validation ===")
    validate(sql)

    print("\n=== Tables du gold ===")
    for (table,) in sql(f"SHOW TABLES FROM {G}"):
        print(f"  {G}.{table} : {scalar(sql, f'SELECT count(*) FROM {G}.{table}')} lignes")

    print("\n=== Top 10 des blocs de vote (vote historique, au moins 10 éditions) ===")
    for row in sql(f"""
        SELECT bloc_rank, from_country, to_country, n_editions, avg_excess, nb_douze_points, is_reciprocal
        FROM {G}.top_blocs ORDER BY bloc_rank LIMIT 10"""):
        print("  ", row)

    conn.close()


if __name__ == "__main__":
    main()
