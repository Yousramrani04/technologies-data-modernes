# TP4 – Orchestration Dagster et streaming Kafka

## 1. Environnement et adaptations
Dagster 1.13.34, dagster-dbt 0.29.34, dbt-core 1.12.8, Kafka 3.8.0 (KRaft, nœud unique), MinIO du TP1. Adaptations par rapport au cahier :
- Le conteneur `kafka` d'un ancien essai (image 3.7.0) existait déjà : il a été supprimé avant de démarrer le nôtre.
- Le dossier du TP1 s'appelle `TP1` : chemin corrigé dans `definitions.py`.
- `DbtCliResource` ne trouvait pas `profiles.yml`, qui est dans `~/.dbt/` : ajout de `profiles_dir`.
- DuckDB récent n'accepte plus `.sql(...).fetchone()` : remplacé par `.execute(...)`.

## 2. Partie A : Dagster
Trois assets : `bronze_orders` (relance `ingest.py`, 3 relances max), `silver_orders` (DuckDB, dédoublonnage), `shopnova_dbt` (`dbt build`). Planification `shopnova_daily` à 6 h (Africa/Casablanca).

Résultats de deux exécutions successives (`dagster job execute`) :

| | Bronze | Silver | fct_orders |
|---|---|---|---|
| Avant | 200 000 | 201 001 | 201 501 |
| Après exécution 1 | 400 000 | 400 000 | 208 247 |
| Après exécution 2 | 600 000 | 600 000 | 214 964 |

Chaque exécution : `RUN_SUCCESS`, `dbt build` 21/21 (PASS=21, ERROR=0), environ 39 s pour la première.

**Idempotence (question 6 de l'étape 3).**
- `bronze_orders` : non idempotent. Chaque exécution ajoute un lot avec de nouveaux UUID (+200 000 lignes).
- `silver_orders` : idempotent pour un Bronze donné (dédoublonnage sur `order_id`, le fichier est réécrit en entier).
- `shopnova_dbt` : idempotent pour un Silver donné (`unique_key` et `delete+insert`).
- `fct_orders` n'est donc pas identique d'une exécution à l'autre, à cause de Bronze. Elle grossit aussi moins vite que Silver (+6 700 contre +200 000) : le modèle incrémental ne relit que la fenêtre des 3 derniers jours (explication probable, non vérifiée par un `--full-refresh`).

[Captures à joindre : graphe Assets > Lineage, exécution réussie, échec simulé avec ses 3 relances, Re-execute from failure.]

## 3. Partie B : Kafka
Topic `orders` : 3 partitions, facteur de réplication 1, leader = broker 1 pour les trois.

**Expérience 1 et 2 : groupe `bronze-writer`.** Le 1er consommateur reçoit seul `[0, 1, 2]`. À chaque arrivée d'un nouveau membre, Kafka redistribue les partitions (rebalance). Avec 4 consommateurs pour 3 partitions, l'un d'eux se retrouve avec `[]` : une partition n'est lue que par un membre du groupe, donc le 4e est inactif.

**Expérience 4 : doublons.** 10 lots écrits dans MinIO. Le Parquet contenait 4 251 lignes pour 2 504 `order_id` distincts, soit 1 009 identifiants présents plusieurs fois. Les offsets validés totalisent 2 504 ; le lag restant (372 messages) correspond aux lots en cours à l'arrêt, qui seront relus.

**Expérience 3 : `kill -9`.** Consommateur tué juste après l'affichage d'un lot de 710 événements. Après redémarrage : 4 962 lignes pour 3 215 distincts, donc 1 009 doublons, inchangés. Le lot avait déjà été validé (commit après l'écriture) : aucun message relu. Pour provoquer un doublon, il faudrait tuer le processus entre l'écriture S3 et le commit. Le redémarré n'a écrit qu'un événement en 60 s ; hypothèse non vérifiée : Kafka attendait l'expiration de la session du consommateur tué.

## 4. Questions

**Q1. Garantie de livraison.** At-least-once. Le commit des offsets est fait après l'écriture dans MinIO : en cas de panne entre les deux, le lot est relu et écrit une seconde fois, mais jamais perdu. Les 1 009 doublons mesurés en sont la conséquence, ici causés par les rebalances.

**Q2. Pourquoi `order_id` comme clé ?** La clé détermine la partition (hachage) : tous les événements d'une même commande vont dans la même partition et restent ordonnés. Sans clé, les messages sont répartis sans lien avec la commande, et l'ordre des événements d'une commande n'est plus garanti.

**Q3. Petits fichiers.** Oui : un fichier par lot de 1 000 événements ou 30 secondes, avec une taille de l'ordre de quelques dizaines de Ko. Cela multiplie les fichiers et ralentit les lectures. Traitement : compaction périodique, comme `rewrite_data_files` d'Iceberg au TP2, ou lots plus grands.

**Q4. Silver idempotent malgré les doublons.** Dédoublonner sur `order_id` en gardant la dernière version (`DISTINCT ON (order_id) ... ORDER BY _ingested_at DESC`), ou écrire en Iceberg avec `MERGE INTO ... ON order_id`. Rejouer le même Bronze donne alors le même Silver.

**Q5. Étape la plus fragile.** `bronze_orders` : chaque exécution ajoute 200 000 lignes avec de nouveaux identifiants (Bronze 200 000 -> 400 000 -> 600 000). Correction : ne dédoubler que des lots réels (ingestion depuis une vraie source avec identifiants stables), ou un chemin de lot déterministe écrasé à chaque exécution.

**Q6. Airflow et Dagster.** Airflow décrit des tâches ordonnées dans un DAG : on dit quoi exécuter et quand. Dagster décrit les assets (tables, fichiers) et leurs dépendances : on dit ce qu'on veut produire, et l'ordre s'en déduit. Sur ce pipeline, Dagster a relié automatiquement `silver.orders` aux modèles dbt qui la lisent (lineage, métadonnées de lignes, relances ciblées). Airflow reste plus répandu et plus riche en connecteurs.
