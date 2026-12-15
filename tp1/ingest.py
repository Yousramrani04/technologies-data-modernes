import io, uuid, random, datetime as dt
import boto3, pandas as pd
from faker import Faker

fake = Faker("fr_FR"); random.seed(42)

s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin",
)

N = 200_000
villes = [fake.city() for _ in range(300)]  # Faker est lent : on génère 300 villes une seule fois

df = pd.DataFrame({
    "order_id":    [str(uuid.uuid4()) for _ in range(N)],
    "customer_id": [random.randint(1, 50_000) for _ in range(N)],
    "order_ts":    pd.Timestamp.now() - pd.to_timedelta(
                       [random.randint(0, 90 * 86400) for _ in range(N)], "s"),
    "city":        random.choices(villes, k=N),
    "amount":      [round(random.uniform(5, 900), 2) for _ in range(N)],
    "status":      random.choices(["PAID", "SHIPPED", "CANCELLED"], k=N),
})

# métadonnées d'ingestion : indispensables en Bronze
batch = uuid.uuid4().hex[:8]
df["_ingested_at"] = dt.datetime.now(dt.timezone.utc)
df["_batch_id"] = batch
day = dt.date.today().isoformat()

import os
os.makedirs("data", exist_ok=True)

for fmt, write in [("csv", df.to_csv), ("parquet", df.to_parquet)]:
    buf = io.BytesIO()
    write(buf, index=False)
    key = f"{fmt}/orders/ingestion_date={day}/{batch}.{fmt}"
    s3.put_object(Bucket="bronze", Key=key, Body=buf.getvalue())
    with open(f"data/orders.{fmt}", "wb") as f:   # copie locale
        f.write(buf.getvalue())
    print(f"{fmt.upper():8} → s3://bronze/{key}  ({buf.tell() / 1e6:.1f} Mo)")