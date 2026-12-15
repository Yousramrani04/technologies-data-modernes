# TP1 : Docker, MinIO, DuckDB



## Mesures
| Mesure            | CSV     | Parquet |
|-------------------|---------|---------|
| Taille sur MinIO  | … Mo    | … Mo    |
| Temps requête     | 0,165 s | 0,017 s |
| Colonnes lues     | 8       | 3       |

Facteur de compression : … (CSV ÷ Parquet)
Parquet est environ 10 fois plus rapide, car il ne lit que les colonnes utiles.

## Réponses
1. DuckDB lit les fichiers directement sur MinIO via le protocole S3 (extension httpfs), sans les copier dans une base.
2. Un fichier Parquet est immuable : passer une commande de PAID à SHIPPED oblige à réécrire un fichier entier.
3. Sans transactions, un lecteur peut voir un lot incomplet ou incohérent.
4. Il faut retrouver et réécrire tous les fichiers contenant ce client, ce qui est coûteux.
5. On garde le CSV ou le JSON pour conserver la donnée exactement telle que reçue de la source.

## Footer Parquet
- 200 000 lignes, 8 colonnes, taille compressée totale ≈ 10,6 Mo
- order_id (UUID) représente ≈ 68 % de la taille : aléatoire, peu compressible
- status (3 valeurs) ne pèse que 51 Ko ; _ingested_at et _batch_id < 1 Ko
  (valeurs constantes)
- La requête lit city + amount + status ≈ 1,07 Mo, soit ≈ 10 % du fichier,
  d'où un gain de vitesse d'environ 10 fois par rapport au CSV

  ### Statistiques min/max du footer
| Colonne      | Min                 | Max                 |
|--------------|---------------------|---------------------|
| customer_id  | 1                   | 50 000              |
| amount       | 5,0                 | 900,0               |
| order_ts     | 2026-08-12          | 2026-11-10          |
| _ingested_at | 22:04:51.655859     | 22:04:51.655859     |

Ces statistiques permettent de sauter des blocs sans les lire (ex. WHERE amount > 1000
ne lit rien, car le max est 900). Un CSV n'a pas de footer : il doit tout lire.
_ingested_at est constante (min = max), d'où ses 824 octets seulement.