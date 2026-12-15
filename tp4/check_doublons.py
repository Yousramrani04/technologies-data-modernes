import duckdb
con = duckdb.connect()
con.execute(open("pipeline/s3_secret.sql").read())
q = "read_parquet('s3://bronze/stream/orders/*/*.parquet')"
print("lignes   :", con.execute(f"select count(*) from {q}").fetchone()[0])
print("distincts:", con.execute(f"select count(distinct order_id) from {q}").fetchone()[0])
print("doublons :", con.execute(f"select count(*) from (select order_id from {q} group by 1 having count(*)>1)").fetchone()[0])
