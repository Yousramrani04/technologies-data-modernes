#!/bin/bash
cd ~/technologies-data-modernes/tp4 && source .venv/bin/activate
timeout -s INT 110 python producer.py > logs/producer2.log 2>&1 &
sleep 3
python consumer.py > logs/k1.log 2>&1 &
PID=$!
for i in $(seq 1 80); do grep -q "écrits dans" logs/k1.log && break; sleep 1; done
kill -9 $PID; echo "consommateur tué (kill -9)"; cat logs/k1.log
sleep 3
timeout -s INT 60 python consumer.py > logs/k2.log 2>&1
echo "##### APRES REDEMARRAGE"; cat logs/k2.log
wait
python check_doublons.py
