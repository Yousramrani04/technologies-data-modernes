#!/bin/bash
cd ~/technologies-data-modernes/tp4 && source .venv/bin/activate
K=/opt/kafka/bin
docker compose up -d && sleep 15
docker exec kafka $K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic orders --partitions 3 --replication-factor 1 --if-not-exists
docker exec kafka $K/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders

timeout -s INT 150 python producer.py > logs/producer.log 2>&1 &
sleep 5
timeout -s INT 120 python consumer.py > logs/c1.log 2>&1 &
sleep 12
timeout -s INT 108 python consumer.py > logs/c2.log 2>&1 &
sleep 12
timeout -s INT 96 python consumer.py > logs/c3.log 2>&1 &
sleep 12
timeout -s INT 84 python consumer.py > logs/c4.log 2>&1 &
wait

echo "##### REPARTITION DES PARTITIONS"; grep -H "partitions" logs/c*.log
echo "##### LOTS ECRITS"; grep -c "écrits dans" logs/c*.log
echo "##### PRODUCTEUR"; tail -2 logs/producer.log
echo "##### GROUPE (offsets, lag)"
docker exec kafka $K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group bronze-writer
echo "##### DOUBLONS"
python - << 'PY'
import duckdb
con = duckdb.connect(); con.execute(open("pipeline/s3_secret.sql").read())
q = "read_parquet('s3://bronze/stream/orders/*/*.parquet')"
print("lignes   :", con.execute(f"select count(*) from {q}").fetchone()[0])
print("distincts:", con.execute(f"select count(distinct order_id) from {q}").fetchone()[0])
print("doublons :", con.execute(f"select count(*) from (select order_id from {q} group by 1 having count(*)>1)").fetchone()[0])
PY
