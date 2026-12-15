# TP2 – Couche Silver avec Spark et Apache Iceberg

**Étudiante :** Yousra El Amrani

## 1. Environnement et adaptations
Pile du cahier (spark-iceberg, iceberg-rest, minio-tp2, mc). Table `demo.silver.orders`, partitionnée par `days(order_ts)`, compression zstd. Source : Parquet Bronze du TP1 (200 000 lignes).
Adaptations :
- `CALL expire_snapshots` n'accepte pas `current_timestamp()` comme argument : remplacé par un littéral de date.
- `TIMESTAMP AS OF` avec l'heure exacte du 1er snapshot échoue : il faut une heure strictement postérieure (11:33:18).
- `remove_orphan_files` échoue (voir section 6).

## 2. Chiffres relevés
| Étape | Lignes | Fichiers | Snapshots |
|---|---|---|---|
| Après écriture Silver (append) | 200 000 | 91 | 1 |
| Après MERGE copy-on-write | 200 500 | 92 | 2 |
| Après MERGE merge-on-read | 201 000 | 97 | 3 |
| Après compaction et expiration | 201 000 | 8 | 5 (6 avant expiration) |

Opérations des snapshots finaux : `append`, `overwrite`, `overwrite`, `append`, `replace` (le `replace` est la compaction).

## 3. Copy-on-write contre merge-on-read (MERGE de 1 500 lignes)
| | Copy-on-write | Merge-on-read |
|---|---|---|
| Durée | 10,0 s | 4,3 s |
| Fichiers de données ajoutés | 3 | 3 |
| Fichiers de données supprimés (réécrits) | 2 | 0 |
| Fichiers de suppression ajoutés | 0 | 2 (position deletes, `content = 1`) |
| Total de fichiers | 91 -> 92 | 92 -> 97 |

**Q1.** En copy-on-write, 2 fichiers de données ont été réécrits ; en merge-on-read, aucun fichier existant n'est réécrit.
**Q2.** Des fichiers `content = 1` (position deletes) listent les lignes supprimées dans les fichiers de données. L'écriture est plus rapide (4,3 s contre 10,0 s), mais chaque lecture doit appliquer ces fichiers, et leur nombre grandit jusqu'à la compaction.
**Q3.** Oui : `WHEN MATCHED AND t.status <> s.status` ne met à jour que les lignes dont le statut diffère. Rejoué avec la même vue, les statuts sont déjà égaux, donc plus aucune mise à jour. Nuance : les lignes insérées avec `uuid()` auraient un nouvel identifiant à chaque rejeu de la vue de test.

## 4. Questions de l'étape 2
**Q1.** Un dossier `order_ts_day=...` par jour présent dans les données. Les commandes couvrent 90 jours et on a mesuré 91 fichiers de données au départ. *Nombre exact de dossiers à confirmer dans la console MinIO.*
**Q2.** Le fichier `s3://warehouse/silver/orders/metadata/00001-e4bce06d-8aaf-4494-817b-3e4777e854bc.metadata.json` contient le schéma, la spécification de partition (`days(order_ts)`) et le `current-snapshot-id`.
**Q3.** Oui, c'est le *hidden partitioning* : Iceberg applique la transformation `days(order_ts)` au prédicat sur `order_ts` et élague les partitions inutiles.

## 5. Time travel, rollback, évolution
- Snapshot initial : 846931672592839534. Avant tout MERGE : PAID 66 772, CANCELLED 66 573, SHIPPED 66 655 (200 000 lignes). `TIMESTAMP AS OF '2026-12-15 11:33:18'` renvoie 200 000.
- `DELETE ... status = 'SHIPPED'` : 201 000 -> 132 345 lignes. `rollback_to_snapshot` : retour à 201 000.
- `ADD COLUMN channel`, `RENAME COLUMN city TO delivery_city`, `amount` en `DECIMAL(12,2)` : sans réécriture des données.
- Partitionnement jour -> mois : 97 fichiers restent en `spec_id = 0`, les nouveaux sont en `spec_id = 1`.

**Q1 (rename).** Iceberg identifie les colonnes par un id et non par leur nom : les anciens fichiers contiennent `city` avec le même id, que le schéma associe maintenant à `delivery_city`.
**Q2 (partitionnement).** Les nouvelles données utilisent la nouvelle spécification (mois). Les anciennes ne sont pas déplacées et gardent la spécification jour ; les deux coexistent.
**Q3 (DECIMAL).** Élargir ne peut perdre aucune valeur existante. Réduire pourrait tronquer ou faire déborder des valeurs : Iceberg l'interdit.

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

