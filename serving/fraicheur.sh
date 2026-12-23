#!/usr/bin/env bash
# C4 – Affiche uniquement l'âge en secondes du dernier indicateur dans MongoDB.
# Utilisé par verify.sh (section 6 : fraîcheur < 300 s).
set -eu

cd "$(dirname "$0")/.."

# Serveur partagé de l'UASZ : pas de docker, lecture directe avec MONGO_URI (compte g5).
if ! command -v docker >/dev/null 2>&1; then
  exec env PYTHONPATH="$PWD${PYTHONPATH:+:$PYTHONPATH}" python3 -m serving.verify_serveur --fraicheur
fi

[ -f .env ] && set -a && . ./.env && set +a

MONGO_ROOT_USER="${MONGO_ROOT_USER:-admin}"
MONGO_DB="${MONGO_DB:-datapulse}"

docker exec mongodb mongosh --quiet \
  -u "$MONGO_ROOT_USER" \
  -p "${MONGO_ROOT_PASSWORD:?MONGO_ROOT_PASSWORD manquant}" \
  --authenticationDatabase admin \
  "$MONGO_DB" \
  --eval '
    const doc = db.indicateurs_temps_reel.find().sort({ computed_at: -1 }).limit(1).next();
    if (!doc || !doc.computed_at) { quit(1); }
    const age = Math.max(0, Math.floor((Date.now() - new Date(doc.computed_at).getTime()) / 1000));
    print(age);
  '
