"""Contrôle rapide de la table bronze."""
import duckdb

DB_PATH = "data/cloveimport.duckdb"  # adapte si tu renommes le fichier

con = duckdb.connect(DB_PATH, read_only=True)

print("=== Lignes par année ===")
print(con.sql("""
    SELECT LEFT(period, 4)                AS annee,
           COUNT(*)                       AS lignes,
           COUNT(DISTINCT reporter_code)  AS pays,
           COUNT(DISTINCT cmd_code)       AS codes,
           COUNT(DISTINCT period)         AS mois
    FROM raw.comtrade_clove_monthly
    GROUP BY 1
    ORDER BY 1
"""))

print("=== Doublons sur la clé de merge (doit être vide) ===")
print(con.sql("""
    SELECT period, reporter_code, partner_code, flow_code, cmd_code, COUNT(*) AS n
    FROM raw.comtrade_clove_monthly
    GROUP BY ALL
    HAVING COUNT(*) > 1
    LIMIT 5
"""))

print("=== Total ===")
print(con.sql("SELECT COUNT(*) AS total FROM raw.comtrade_clove_monthly"))