# TP3 – Couche Gold avec dbt, DuckDB et Soda

## 1. Environnement et adaptations
dbt-core 1.12.8, adaptateur dbt-duckdb (DuckDB), Soda Core 3.5.6, Python 3.12. Source : `orders.parquet` exporté à la fin du TP2 (201 001 lignes) et `customers.parquet` (50 000 clients générés).

Deux adaptations par rapport au cahier :
- DuckDB n'a pas de fonction `initcap` : elle est remplacée par `upper(left(x,1)) || lower(substr(x,2))`. Suffisant ici, car les villes ont un seul mot.
- Soda Core 3.x importe `distutils`, absent de Python 3.12 : installation de `setuptools<81`.

## 2. Résultats
- `dbt build` : 20 éléments en succès, 0 erreur (1 seed, 2 vues de staging, 3 tables, 1 modèle incrémental, 13 tests).
- 13 tests dbt, dont un test métier (`assert_ca_journalier_positif`), des tests `unique`, `not_null`, `accepted_values` et `relationships`. Un test est en sévérité `warn` (`amount`).
- Contrat appliqué sur `dim_customers` (types et contrainte `not_null`).
- `dbt source freshness` : PASS sur `silver.orders`.
- Soda : 9 contrôles sur 9 réussis (volume `row_count`, doublons, valeurs manquantes, valeurs valides, moyenne, fraîcheur, schéma, minimum du chiffre d'affaires).
- Documentation et graphe de lineage générés avec `dbt docs generate` puis `dbt docs serve`.

## 3. Expérience sur l'incrémental
Les mesures figurent en annexe. Observations :
- À la 2e exécution, rien n'est ajouté : le modèle ne relit que la fenêtre de 3 jours.
- L'incrémental relit toute la fenêtre de 3 jours, donc plus que les 500 lignes ajoutées (voir le nombre de lignes de la fenêtre en annexe).
- Le `--full-refresh` supprime la table et la reconstruit entièrement depuis la source.
- Observation lors d'un premier essai : 500 lignes ajoutées par un test précédent sont restées dans `fct_orders` alors qu'elles avaient disparu du Parquet source (201 501 lignes au lieu de 201 001), jusqu'au `--full-refresh`. Explication la plus probable : le `delete+insert` ne touche que les lignes présentes dans le nouveau lot. Cela montre qu'un modèle incrémental ne supprime pas les lignes disparues de la source.

## 4. Questions

**Q1. Grain.** `fct_orders` : une ligne par commande (`order_id` unique, vérifié par un test). Le mart `mart_ca_journalier` est un agrégat : une ligne par jour et par segment client. `dim_customers` : une ligne par client. `dim_date` : une ligne par jour.

**Q2. Commande qui passe de PAID à CANCELLED dix jours après sa création.** Non, elle n'est pas mise à jour. Le filtre incrémental porte sur la date de création (`ordered_at`) avec une fenêtre de 3 jours, donc une commande vieille de 10 jours n'est plus relue. Correction : filtrer sur une date de dernière modification. Le Silver en a une (`_ingested_at`, mise à jour par le MERGE du TP2). Il faut l'exposer dans `stg_orders`, puis filtrer `where _ingested_at > (select max(_ingested_at) from {{ this }})`. Avec `unique_key = order_id`, la ligne modifiée remplace l'ancienne. Alternative moins fine : élargir la fenêtre et faire un `--full-refresh` périodique.

**Q3. Pourquoi vues en staging et tables en marts ?** Le staging ne fait que renommer et typer : une vue ne stocke rien, reste toujours à jour avec la source et coûte presque rien à calculer. Les marts sont lus souvent par les analystes et les outils de BI : les matérialiser en tables évite de recalculer les jointures et agrégations à chaque requête, et fournit des données stables.

**Q4. Test dbt et contrôle Soda.** Un test dbt s'exécute pendant le build, sur les modèles qu'il vient de construire, et bloque les modèles en aval s'il échoue (voir les `SKIP` quand un modèle échoue). Il est adapté aux règles de modélisation : unicité de `order_id`, clé étrangère `customer_id`. Un contrôle Soda s'exécute indépendamment de la transformation, sur les données en production, et surveille des seuils : volume minimal, fraîcheur (`freshness(ordered_at) < 2d`), moyenne attendue. Il est adapté pour détecter qu'un flux s'est arrêté ou a changé de comportement.

**Q5. SCD de type 2 sur le segment client.** Un snapshot dbt avec la stratégie `check` sur la colonne `segment` : à chaque changement de segment, l'ancienne ligne est fermée (`dbt_valid_to`) et une nouvelle est ouverte (`dbt_valid_from`). Fichier `snapshots/snap_customers_segment.sql` :

```sql
{% snapshot snap_customers_segment %}
{{ config(target_schema='snapshots', unique_key='customer_id',
          strategy='check', check_cols=['segment']) }}
select customer_id, segment from {{ ref('stg_customers') }}
{% endsnapshot %}
```

## 5. Captures à joindre
[graphe de lineage (dbt docs)] [sortie de dbt build] [résultat du scan Soda] [sortie de dbt test]

## Annexe : mesures de l'expérience incrémentale (exécution propre)

| Étape | Lignes dans fct_orders | Durée (s) |
|---|---|---|
| 1. dbt build --full-refresh (construction complète) | 201001 | 9.324 |
| 2. dbt build (rien de nouveau, incrémental) | 201001 | 5.783 |
| 3. Après ajout de 500 commandes, dbt build -s fct_orders | 201501 | 5.038 |
| 4. dbt build --full-refresh -s fct_orders | 201501 | 7.762 |

Lignes de la fenêtre de 3 jours relues par l'incrémental à l'étape 3 : 1501.

Note : les durées sont dominées par le démarrage de dbt (environ 4 s). Sur 200 000 lignes, le gain de l'incrémental est faible ; il devient net sur de gros volumes.
