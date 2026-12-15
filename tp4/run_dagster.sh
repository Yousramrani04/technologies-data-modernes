#!/bin/bash
cd ~/technologies-data-modernes/tp4 && source .venv/bin/activate
export DAGSTER_HOME=$HOME/dagster_home; mkdir -p $DAGSTER_HOME
export DAGSTER_DBT_PARSE_PROJECT_ON_LOAD=1
cnt() { python -c "import duckdb; print(duckdb.connect('../tp3/shopnova/shopnova.duckdb', read_only=True).execute('select count(*) from fct_orders').fetchone()[0])"; }
echo "fct_orders avant :"; cnt
for i in 1 2; do
  echo "##### EXECUTION $i"
  (cd pipeline && dagster job execute -f definitions.py -j shopnova_daily 2>&1 | grep -E "RUN_SUCCESS|RUN_FAILURE|STEP_FAILURE|nb_lignes|Error" | tail -8)
  echo "fct_orders apres execution $i :"; cnt
done
