#!/bin/bash
cd ~/technologies-data-modernes/tp3 && source .venv/bin/activate
cp ../tp2/notebooks/data/silver/orders.parquet data/silver/orders.parquet
cd shopnova
TIMEFORMAT=%R
cnt() { dbt show --inline "select count(*) as n from {{ ref('fct_orders') }}" 2>&1 | grep -E "^\| *[0-9]" | tail -1 | tr -dc '0-9'; }
fen() { dbt show --inline "select count(*) as n from {{ ref('stg_orders') }} where ordered_at > (select max(ordered_at) from {{ ref('fct_orders') }}) - interval 3 day" 2>&1 | grep -E "^\| *[0-9]" | tail -1 | tr -dc '0-9'; }

D1=$( { time dbt build --full-refresh > ../build1.log 2>&1; } 2>&1 ); N1=$(cnt)
D2=$( { time dbt build > ../build2.log 2>&1; } 2>&1 ); N2=$(cnt)
(cd .. && python add_orders.py)
W=$(fen)
D3=$( { time dbt build -s fct_orders > ../build3.log 2>&1; } 2>&1 ); N3=$(cnt)
D4=$( { time dbt build --full-refresh -s fct_orders > ../build4.log 2>&1; } 2>&1 ); N4=$(cnt)

cat > ../tp3_mesures.txt << EOM

## Annexe : mesures de l'expérience incrémentale (exécution propre)

| Étape | Lignes dans fct_orders | Durée (s) |
|---|---|---|
| 1. dbt build --full-refresh (construction complète) | $N1 | $D1 |
| 2. dbt build (rien de nouveau, incrémental) | $N2 | $D2 |
| 3. Après ajout de 500 commandes, dbt build -s fct_orders | $N3 | $D3 |
| 4. dbt build --full-refresh -s fct_orders | $N4 | $D4 |

Lignes de la fenêtre de 3 jours relues par l'incrémental à l'étape 3 : $W.
EOM
cat ../tp3_mesures.txt

echo "##### BUILD 1 (fin du log)"; tail -4 ../build1.log
echo "##### MART"
dbt show --inline "select * from {{ ref('mart_ca_journalier') }} order by order_date desc" --limit 10 2>&1 | tail -16

cat > snapshots/snap_customers_segment.sql << 'SNAP'
{% snapshot snap_customers_segment %}
{{ config(target_schema='snapshots', unique_key='customer_id', strategy='check', check_cols=['segment']) }}
select customer_id, segment from {{ ref('stg_customers') }}
{% endsnapshot %}
SNAP
echo "##### SNAPSHOT SCD2"; dbt snapshot 2>&1 | tail -5
dbt docs generate 2>&1 | tail -2
echo "##### SODA"
cd .. && soda scan -d shopnova -c soda/configuration.yml soda/checks.yml 2>&1 | tail -14
