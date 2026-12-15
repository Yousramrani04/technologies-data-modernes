import os
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("tp2_suite4").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
T = "demo.silver.orders"
print("fichiers:", spark.sql(f"SELECT count(*) c FROM {T}.files").first().c)
print("snapshots:", spark.sql(f"SELECT count(*) c FROM {T}.snapshots").first().c)
spark.sql(f"SELECT snapshot_id, committed_at, operation FROM {T}.snapshots ORDER BY committed_at").show(truncate=False)
spark.sql(f"SELECT content, count(*) nb FROM {T}.files GROUP BY content").show()
spark.sql(f"SELECT spec_id, count(*) nb FROM {T}.files GROUP BY spec_id").show()
os.makedirs("/home/iceberg/notebooks/data/silver", exist_ok=True)
df = spark.table(T).toPandas()
df.to_parquet("/home/iceberg/notebooks/data/silver/orders.parquet", index=False)
print(len(df), "lignes exportees")
print(df.dtypes)
