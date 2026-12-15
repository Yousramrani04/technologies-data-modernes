import os, time
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("tp2_suite").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
T = "demo.silver.orders"
M = {}  # mesures pour le rapport

def titre(t): print("\n" + "=" * 70 + "\n" + t + "\n" + "=" * 70)
def nb_files(): return spark.sql(f"SELECT count(*) c FROM {T}.files").first().c
def nb_snaps(): return spark.sql(f"SELECT count(*) c FROM {T}.snapshots").first().c
def nb_rows(): return spark.sql(f"SELECT count(*) c FROM {T}").first().c
def snaps():
    spark.sql(f"""SELECT snapshot_id, committed_at, operation,
      summary['added-records'] added_rec, summary['deleted-records'] deleted_rec,
      summary['added-data-files'] added_files, summary['deleted-data-files'] deleted_files,
      summary['added-delete-files'] added_delete_files
      FROM {T}.snapshots ORDER BY committed_at""").show(truncate=False)

def make_updates():
    shipped = spark.sql(f"""SELECT order_id, customer_id, order_ts, city, amount,
        'SHIPPED' AS status, current_timestamp() AS _ingested_at
        FROM {T} WHERE status = 'PAID' LIMIT 1000""")
    new = spark.sql(f"""SELECT uuid() AS order_id, customer_id, current_timestamp() AS order_ts,
        city, amount, 'PAID' AS status, current_timestamp() AS _ingested_at
        FROM {T} LIMIT 500""")
    rows = shipped.unionByName(new).collect()
    fixed = spark.createDataFrame(rows, shipped.schema)
    fixed.createOrReplaceTempView("updates")
    print("updates :", fixed.count(), "lignes")

MERGE = f"""MERGE INTO {T} t USING updates s ON t.order_id = s.order_id
WHEN MATCHED AND t.status <> s.status THEN
  UPDATE SET t.status = s.status, t._ingested_at = s._ingested_at
WHEN NOT MATCHED THEN INSERT *"""

# ---------- Sécurité ----------
if "channel" in [c.name for c in spark.table(T).schema.fields]:
    print("Script deja execute (colonne channel presente). Arret."); raise SystemExit

titre("0. ETAT DE DEPART")
print("lignes:", nb_rows(), "| fichiers:", nb_files(), "| snapshots:", nb_snaps())
snap_initial = spark.sql(f"SELECT snapshot_id, committed_at FROM {T}.snapshots ORDER BY committed_at").first()
M["initial"] = (nb_rows(), nb_files(), nb_snaps())

# ---------- MERGE copy-on-write ----------
titre("1. MERGE COPY-ON-WRITE")
if nb_snaps() == 1:
    make_updates()
    f0 = nb_files(); t0 = time.time()
    spark.sql(MERGE)
    d = round(time.time() - t0, 1)
    print("Duree COW:", d, "s | fichiers avant:", f0, "apres:", nb_files())
    M["cow"] = (d, f0, nb_files(), nb_rows())
else:
    print("MERGE COW deja fait : on ne le refait pas.")
snaps()
spark.sql(f"SELECT content, count(*) nb FROM {T}.files GROUP BY content").show()
print("lignes:", nb_rows())
spark.sql(f"SELECT status, count(*) nb FROM {T} GROUP BY status").show()

# ---------- MERGE merge-on-read ----------
titre("2. MERGE MERGE-ON-READ (nouveau lot)")
spark.sql(f"""ALTER TABLE {T} SET TBLPROPERTIES (
 'write.merge.mode'='merge-on-read','write.update.mode'='merge-on-read','write.delete.mode'='merge-on-read')""")
make_updates()
f1 = nb_files(); t0 = time.time()
spark.sql(MERGE)
d = round(time.time() - t0, 1)
print("Duree MOR:", d, "s | fichiers avant:", f1, "apres:", nb_files())
M["mor"] = (d, f1, nb_files(), nb_rows())
snaps()
spark.sql(f"SELECT content, count(*) nb FROM {T}.files GROUP BY content").show()
print("(content: 0 = donnees, 1 = position deletes, 2 = equality deletes)")
print("lignes:", nb_rows())

# ---------- Time travel / rollback ----------
titre("3. TIME TRAVEL ET ROLLBACK")
sid0 = snap_initial.snapshot_id
print("Snapshot initial:", sid0)
print("VERSION AS OF snapshot initial (avant tout MERGE):")
spark.sql(f"SELECT status, count(*) nb FROM {T} VERSION AS OF {sid0} GROUP BY status").show()
ts = snap_initial.committed_at.strftime("%Y-%m-%d %H:%M:%S")
print("TIMESTAMP AS OF", ts)
spark.sql(f"SELECT count(*) nb FROM {T} TIMESTAMP AS OF '{ts}'").show()

sid_avant_delete = spark.sql(f"SELECT snapshot_id FROM {T}.snapshots ORDER BY committed_at DESC").first().snapshot_id
n_avant = nb_rows()
spark.sql(f"DELETE FROM {T} WHERE status = 'SHIPPED'")
print("Apres DELETE SHIPPED: lignes =", nb_rows(), "(avant:", n_avant, ")")
spark.sql(f"CALL demo.system.rollback_to_snapshot('silver.orders', {sid_avant_delete})").show(truncate=False)
print("Apres ROLLBACK: lignes =", nb_rows())
M["rollback"] = (n_avant, nb_rows())

# ---------- Schema et partitionnement ----------
titre("4. EVOLUTION DU SCHEMA ET DU PARTITIONNEMENT")
spark.sql(f"ALTER TABLE {T} ADD COLUMN channel STRING")
spark.sql(f"ALTER TABLE {T} RENAME COLUMN city TO delivery_city")
spark.sql(f"ALTER TABLE {T} ALTER COLUMN amount TYPE DECIMAL(12,2)")
spark.sql(f"DESCRIBE {T}").show(truncate=False)
print("Anciennes lignes lisibles apres RENAME :")
spark.sql(f"SELECT order_id, delivery_city, amount, channel FROM {T} LIMIT 3").show(truncate=False)
spark.sql(f"ALTER TABLE {T} REPLACE PARTITION FIELD order_ts_day WITH months(order_ts)")
spark.sql(f"SELECT * FROM {T}.partitions").show(5, truncate=False)
# ecriture d'un petit lot pour voir la nouvelle partition (mois)
spark.sql(f"""INSERT INTO {T}
 SELECT uuid(), 1, current_timestamp(), 'Rabat', CAST(10.00 AS DECIMAL(12,2)), 'PAID', current_timestamp(), 'WEB'""")
spark.sql(f"SELECT partition, spec_id, record_count FROM {T}.partitions ORDER BY spec_id").show(5, truncate=False)

# ---------- Maintenance ----------
titre("5. MAINTENANCE")
f_av, s_av = nb_files(), nb_snaps()
spark.sql(f"""CALL demo.system.rewrite_data_files(table => 'silver.orders',
  options => map('target-file-size-bytes','134217728'))""").show(truncate=False)
spark.sql(f"""CALL demo.system.expire_snapshots(table => 'silver.orders',
  older_than => current_timestamp(), retain_last => 5)""").show(truncate=False)
spark.sql("CALL demo.system.remove_orphan_files(table => 'silver.orders')").show(5, truncate=False)
print(f"Fichiers: {f_av} -> {nb_files()} | Snapshots: {s_av} -> {nb_snaps()}")
M["maintenance"] = (f_av, nb_files(), s_av, nb_snaps())

# ---------- Export ----------
titre("6. EXPORT POUR LE TP3")
os.makedirs("/home/iceberg/notebooks/data/silver", exist_ok=True)
df = spark.table(T).toPandas()
df.to_parquet("/home/iceberg/notebooks/data/silver/orders.parquet", index=False)
print(len(df), "lignes exportees")
print(df.dtypes)

titre("RESUME POUR TP2.md")
for k, v in M.items(): print(k, "->", v)
