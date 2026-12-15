
## 6. Maintenance
- `rewrite_data_files` : 95 fichiers réécrits, 5 créés, 6 813 099 octets, 0 échec.
- `expire_snapshots` : 93 fichiers de suppression, 2 manifests et 1 manifest list supprimés ; 6 snapshots avant, 5 après.
- `remove_orphan_files` : échec `No FileSystem for scheme "s3"`. L'action liste le dossier via Hadoop, qui n'a pas de pilote `s3` dans cette image Spark. Non résolu : limite de l'image du cahier.

## 7. Export
Table exportée en Parquet pour le TP3 : 201 001 lignes, avec `delivery_city` et `channel`. Ce fichier a ensuite été remplacé par la sortie de l'asset Dagster `silver_orders` au TP4.

## 8. Schéma annoté de `metadata/`

    s3://warehouse/silver/orders/
    ├── data/                          fichiers Parquet, un sous-dossier par partition
    │   ├── order_ts_day=.../          spec 0 (jour)
    │   └── order_ts_month=.../        spec 1 (mois)
    └── metadata/
        ├── 0000N-<uuid>.metadata.json   schéma, specs de partition, snapshots
        ├── snap-<id>-....avro           manifest list : manifests d'un snapshot
        └── <uuid>-m0.avro               manifest : fichiers et statistiques

Le catalogue REST ne stocke que le pointeur vers le dernier `metadata.json` ; un commit remplace ce pointeur de façon atomique.

