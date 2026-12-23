#!/usr/bin/env bash
# verify.sh – état de la plateforme DataPulse en moins de 2 minutes.
#
#   ./verify.sh            (ou : make verify)
#
# Sections :
#   1. services Docker actifs          4. nombre de lignes par zone (bronze / silver / gold)
#   2. mémoire totale (profil léger)   5. dernier run Airflow
#   3. dernier message Kafka + débit   6. fraîcheur de la restitution (NoSQL + streaming)
#
# Code de sortie : 0 si tout est OK, 1 sinon. Chaque étape a sa propre limite de temps.
#
# Deux modes : poste local (docker-compose, ci-dessous) et serveur partagé de l'UASZ sans docker
# (serving/verify_serveur.py, choisi automatiquement ; forcer avec VERIFY_MODE=serveur).

set -u
cd "$(dirname "$0")"

# Serveur partagé de l'UASZ (terminal JupyterLab) : pas de docker, services joints par leur nom.
if [ "${VERIFY_MODE:-}" = "serveur" ] || ! command -v docker >/dev/null 2>&1; then
  exec env PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}" python3 -m serving.verify_serveur "$@"
fi

[ -f .env ] && set -a && . ./.env && set +a
KAFKA_TOPIC="${KAFKA_TOPIC:-evenements}"
DAG_ID="${DAG_ID:-datapulse_daily_pipeline}"
ECHECS=0
DEBUT=$(date +%s)

ok()   { printf "  \033[32m[OK]\033[0m %s\n" "$1"; }
ko()   { printf "  \033[31m[KO]\033[0m %s\n" "$1"; ECHECS=$((ECHECS + 1)); }
info() { printf "       %s\n" "$1"; }

echo "=== DataPulse – vérification du $(date '+%Y-%m-%d %H:%M:%S %Z') ==="

# ---------------------------------------------------------------- 1. services
echo "1. Services actifs"
for svc in proxy kafka kafdrop producer namenode datanode postgres spark-master spark-worker \
           airflow-webserver airflow-scheduler mongodb metabase spark-streaming api; do
  etat=$(docker inspect -f '{{.State.Status}}{{if .State.Health}} ({{.State.Health.Status}}){{end}}' "$svc" 2>/dev/null)
  case "$etat" in
    running|"running (healthy)") ok "$svc" ;;
    "") ko "$svc : absent" ;;
    *) ko "$svc : $etat" ;;
  esac
done
# Services des parties C (base NoSQL, tableau de bord, streaming) : vérifiés s'ils existent.
for svc in ${EXTRA_SERVICES:-}; do
  [ "$(docker inspect -f '{{.State.Running}}' "$svc" 2>/dev/null)" = "true" ] && ok "$svc" || ko "$svc"
done

# ---------------------------------------------------------------- 2. mémoire
echo "2. Mémoire utilisée (profil léger : < 11 Go)"
total_mio=$(docker stats --no-stream --format '{{.MemUsage}}' 2>/dev/null | awk '
  { split($1, a, /[A-Za-z]+/); v = a[1]; u = $1; gsub(/[0-9.]/, "", u)
    if (u == "GiB") v *= 1024; else if (u == "KiB") v /= 1024; else if (u == "B") v /= 1048576
    s += v }
  END { printf "%d", s }')
if [ -n "$total_mio" ] && [ "$total_mio" -lt 11264 ]; then
  ok "$(awk -v m="$total_mio" 'BEGIN { printf "%.1f Go", m / 1024 }') pour l'ensemble des conteneurs"
else
  ko "mémoire totale : ${total_mio:-inconnue} Mio"
fi

# ---------------------------------------------------------------- 3. Kafka
echo "3. Flux Kafka (topic $KAFKA_TOPIC)"
dernier=$(timeout 20 docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic "$KAFKA_TOPIC" --max-messages 1 --timeout-ms 15000 2>/dev/null | head -c 300)
if [ -n "$dernier" ]; then ok "dernier message : $dernier"; else ko "aucun message reçu en 15 s"; fi

offsets() {
  timeout 15 docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 \
    --topic "$KAFKA_TOPIC" 2>/dev/null | awk -F: '{ s += $3 } END { print s + 0 }'
}
o1=$(offsets); sleep 5; o2=$(offsets)
debit=$(( (o2 - o1) / 5 ))
partitions=$(timeout 15 docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 \
  --topic "$KAFKA_TOPIC" 2>/dev/null | wc -l)
if [ "$debit" -ge 10 ]; then ok "débit : $debit événements/s sur $partitions partition(s)"; else ko "débit : $debit événements/s (< 10)"; fi

# ---------------------------------------------------------------- 4. lakehouse
echo "4. Lignes par zone (tables Iceberg, catalogue lakehouse)"
requete="
SELECT 'bronze.openmeteo_archive (fichiers)', COUNT(*) FROM lakehouse.bronze.openmeteo_archive_raw UNION ALL
SELECT 'bronze.kafka_evenements_raw', COUNT(*) FROM lakehouse.bronze.kafka_evenements_raw UNION ALL
SELECT 'silver.mesures_meteo', COUNT(*) FROM lakehouse.silver.mesures_meteo UNION ALL
SELECT 'silver.mesures_capteurs', COUNT(*) FROM lakehouse.silver.mesures_capteurs UNION ALL
SELECT 'silver.quarantaine', COUNT(*) FROM lakehouse.silver.quarantaine UNION ALL
SELECT 'gold.fait_mesure_meteo', COUNT(*) FROM lakehouse.gold.fait_mesure_meteo UNION ALL
SELECT 'gold.indicateurs_temps_reel', COUNT(*) FROM lakehouse.gold.indicateurs_temps_reel"
comptes=$(timeout 75 docker exec spark-master /opt/spark/bin/spark-sql --master 'local[1]' \
  --conf spark.ui.enabled=false -S -e "$requete" 2>/dev/null)
if [ -n "$comptes" ]; then
  while IFS=$'\t' read -r table n; do
    if [ "${n:-0}" -gt 0 ] 2>/dev/null; then ok "$table : $n"; else ko "$table : ${n:-?}"; fi
  done <<< "$comptes"
else
  ko "requête Spark SQL impossible (tables absentes ou Spark indisponible)"
fi

# ---------------------------------------------------------------- 5. Airflow
echo "5. Dernier run Airflow ($DAG_ID)"
run=$(timeout 30 docker exec airflow-scheduler airflow dags list-runs -d "$DAG_ID" -o plain 2>/dev/null \
  | awk 'NR == 2 { print $3, $2, $4 }')   # état, run_id, date logique
case "$run" in
  success*) ok "$run" ;;
  "") ko "aucun run trouvé" ;;
  *) ko "$run" ;;
esac

# ---------------------------------------------------------------- 6. restitution
echo "6. Fraîcheur de la restitution (< 5 min attendu)"
# Le script de la partie C (serving/fraicheur.sh) affiche l'âge en secondes du dernier indicateur.
if [ -x serving/fraicheur.sh ]; then
  age=$(timeout 20 serving/fraicheur.sh 2>/dev/null)
  if [ -n "$age" ] && [ "$age" -lt 300 ] 2>/dev/null; then ok "dernier indicateur il y a ${age} s"; else ko "âge du dernier indicateur : ${age:-inconnu} s"; fi
else
  ko "serving/fraicheur.sh absent (partie C)"
fi

# ---------------------------------------------------------------- bilan
duree=$(( $(date +%s) - DEBUT ))
echo "=== Fin : $ECHECS problème(s), durée ${duree} s ==="
[ "$ECHECS" -eq 0 ]
