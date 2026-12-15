import os
from datetime import timedelta
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("tp2_suite2").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
T = "demo.silver.orders"
M = {}

def titre(t): print("\n" + "=" * 70 + "\n" + t + "\n" + "=" * 70)
def nb_files(): return spark.sql(f"SELECT count(*) c FROM {T}.files").first().c
def nb_snaps(): return spark.sql(f"SELECT count(*) c FROM {T}.snapshots").first().c
def nb_rows(): return spark.sql(f"SELECT count(*) c FROM {T}").first().c

if "channel" in [c.name for c in spark.table(T).schema.fields]:
    print("Deja execute (colonne channel presente). Arret."); raise SystemExit

titre("0. ETAT DE DEPART")
print("lignes:", nb_rows(), "| fichiers:", nb_files(), "| snapshots:", nb_snaps())

titre("3. TIME TRAVEL ET ROLLBACK")
first = spark.sql(f"SELECT snapshot_id, committed_at FROM {T}.snapshots ORDER BY committed_at").first()
ts = (first.committed_at + timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")
print("TIMESTAMP AS OF", ts, "(juste apres le 1er snapshot, avant les MERGE)")
spark.sql(f"SELECT count(*) nb FROM {T} TIMESTAMP AS OF '{ts}'").show()

sid_avant_delete = spark.sql(f"SELECT snapshot_id FROM {T}.snapshots ORDER BY committed_at DESC").first().snapshot_id
n_avant = nb_rows()
spark.sql(f"DELETE FROM {T} WHERE status = 'SHIPPED'")
print("Apres DELETE SHIPPED: lignes =", nb_rows(), "(avant:", n_avant, ")")
spark.sql(f"CALL demo.system.rollback_to_snapshot('silver.orders', {sid_avant_delete})").show(truncate=False)
print("Apres ROLLBACK: lignes =", nb_rows())
M["rollback"] = (n_avant, nb_rows())

titre("4. EVOLUTION DU SCHEMA ET DU PARTITIONNEMENT")
spark.sql(f"ALTER TABLE {T} ADD COLUMN channel STRING")
spark.sql(f"ALTER TABLE {T} RENAME COLUMN city TO delivery_city")
spark.sql(f"ALTER TABLE {T} ALTER COLUMN amount TYPE DECIMAL(12,2)")
spark.sql(f"DESCRIBE {T}").show(truncate=False)
spark.sql(f"SELECT order_id, delivery_city, amount, channel FROM {T} LIMIT 3").show(truncate=False)
spark.sql(f"ALTER TABLE {T} REPLACE PARTITION FIELD order_ts_day WITH months(order_ts)")
spark.sql(f"""INSERT INTO {T}
 SELECT uuid(), 1, current_timestamp(), 'Rabat', CAST(10.00 AS DECIMAL(12,2)), 'PAID', current_timestamp(), 'WEB'""")
spark.sql(f"SELECT partition, spec_id, record_count FROM {T}.partitions ORDER BY spec_id").show(5, truncate=False)
spark.sql(f"SELECT spec_id, count(*) nb FROM {T}.files GROUP BY spec_id").show()

titre("5. MAINTENANCE")
f_av, s_av = nb_files(), nb_snaps()
spark.sql(f"""CALL demo.system.rewrite_data_files(table => 'silver.orders',
  options => map('target-file-size-bytes','134217728'))""").show(truncate=False)
spark.sql(f"""CALL demo.system.expire_snapshots(table => 'silver.orders',
  older_than => current_timestamp(), retain_last => 5)""").show(truncate=False)
spark.sql("CALL demo.system.remove_orphan_files(table => 'silver.orders')").show(5, truncate=False)
print(f"Fichiers: {f_av} -> {nb_files()} | Snapshots: {s_av} -> {nb_snaps()}")
spark.sql(f"SELECT content, count(*) nb FROM {T}.files GROUP BY content").show()
M["maintenance"] = (f_av, nb_files(), s_av, nb_snaps())

titre("6. EXPORT POUR LE TP3")
os.makedirs("/home/iceberg/notebooks/data/silver", exist_ok=True)
df = spark.table(T).toPandas()
df.to_parquet("/home/iceberg/notebooks/data/silver/orders.parquet", index=False)
print(len(df), "lignes exportees")

titre("RESUME POUR TP2.md")
for k, v in M.items(): print(k, "->", v)
