#!/bin/bash
cd ~/technologies-data-modernes/tp3 && source .venv/bin/activate
cp ../tp2/notebooks/data/silver/orders.parquet data/silver/orders.parquet
cd shopnova
cnt() { dbt show --inline "select count(*) as n from {{ ref('fct_orders') }}" 2>&1 | grep -E "^\| *[0-9]|n *\|" | tail -2; }

echo "##### BUILD 1 (complet)";  time (dbt build 2>&1 | tail -12); echo "fct_orders:"; cnt
echo "##### BUILD 2 (incremental, rien de nouveau)"; time (dbt build 2>&1 | tail -6); echo "fct_orders:"; cnt
echo "##### AJOUT DE 500 COMMANDES"
(cd .. && python add_orders.py)
time (dbt build -s fct_orders 2>&1 | tail -8); echo "fct_orders apres incremental:"; cnt
echo "##### FULL REFRESH"
time (dbt build --full-refresh -s fct_orders 2>&1 | tail -6); echo "fct_orders apres full-refresh:"; cnt
echo "##### MART"
dbt show --inline "select * from {{ ref('mart_ca_journalier') }} order by order_date desc limit 10" 2>&1 | tail -16
echo "##### TESTS (liste)"; dbt ls --resource-type test 2>&1 | tail -20
echo "##### FRAICHEUR + DOCS"; dbt source freshness 2>&1 | tail -4; dbt docs generate 2>&1 | tail -2
echo "##### SODA"
cd .. && soda scan -d shopnova -c soda/configuration.yml soda/checks.yml 2>&1 | tail -30
