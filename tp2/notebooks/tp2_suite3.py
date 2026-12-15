import os
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("tp2_suite3").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
T = "demo.silver.orders"

def titre(t): print("\n" + "=" * 70 + "\n" + t + "\n" + "=" * 70)
def nb_files(): return spark.sql(f"SELECT count(*) c FROM {T}.files").first().c
def nb_snaps(): return spark.sql(f"SELECT count(*) c FROM {T}.snapshots").first().c

titre("5 (suite). MAINTENANCE")
print("Avant : fichiers =", nb_files(), "| snapshots =", nb_snaps())
ts = spark.sql("SELECT date_format(current_timestamp() + INTERVAL 1 MINUTE, 'yyyy-MM-dd HH:mm:ss') d").first().d
spark.sql(f"""CALL demo.system.expire_snapshots(table => 'silver.orders',
  older_than => TIMESTAMP '{ts}', retain_last => 5)""").show(truncate=False)
spark.sql("CALL demo.system.remove_orphan_files(table => 'silver.orders')").show(5, truncate=False)
print("Apres : fichiers =", nb_files(), "| snapshots =", nb_snaps())
spark.sql(f"SELECT content, count(*) nb FROM {T}.files GROUP BY content").show()
spark.sql(f"""SELECT snapshot_id, committed_at, operation FROM {T}.snapshots
  ORDER BY committed_at""").show(truncate=False)

titre("6. EXPORT POUR LE TP3")
os.makedirs("/home/iceberg/notebooks/data/silver", exist_ok=True)
df = spark.table(T).toPandas()
df.to_parquet("/home/iceberg/notebooks/data/silver/orders.parquet", index=False)
print(len(df), "lignes exportees")
print(df.dtypes)
