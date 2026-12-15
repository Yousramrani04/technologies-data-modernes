# Technologies Data Modernes – ShopNova

**Groupe :** [Prénom Nom], [Prénom Nom], [Prénom Nom]
**Sujet du projet :** [sujet choisi]

## Contenu
- `tp1/` : MinIO, ingestion Bronze, DuckDB
- `tp2/` : Spark + Iceberg (Silver)
- `tp3/` : dbt + Soda (Gold)
- `tp4/` : Dagster + Kafka

## Lancement
1. `cd tp1 && docker compose up -d` (MinIO)
2. `cd tp4 && docker compose up -d` (Kafka)
3. `cd tp4/pipeline && source ../.venv/bin/activate`
4. `export DAGSTER_HOME=$HOME/dagster_home && dagster dev -f definitions.py`
5. Interface : http://localhost:3000

Chaque TP a son compte rendu `TPn.md` dans son dossier.
