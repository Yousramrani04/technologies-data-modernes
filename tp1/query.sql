INSTALL httpfs; LOAD httpfs;

CREATE SECRET minio (
   TYPE S3, KEY_ID 'minioadmin', SECRET 'minioadmin',
   ENDPOINT 'localhost:9000', URL_STYLE 'path', USE_SSL false
);

.timer on

-- Requête 1 : CSV (toutes les colonnes doivent être lues)
SELECT city, count(*) AS nb, round(sum(amount), 2) AS ca
FROM read_csv_auto('s3://bronze/csv/orders/*/*.csv')
WHERE status = 'PAID'
GROUP BY city ORDER BY ca DESC LIMIT 10;

-- Requête 2 : même calcul sur Parquet
SELECT city, count(*) AS nb, round(sum(amount), 2) AS ca
FROM read_parquet('s3://bronze/parquet/orders/*/*.parquet',
                  hive_partitioning = true)
WHERE status = 'PAID'
GROUP BY city ORDER BY ca DESC LIMIT 10;

-- Le plan montre les colonnes réellement lues
EXPLAIN ANALYZE SELECT sum(amount)
FROM read_parquet('s3://bronze/parquet/orders/*/*.parquet');