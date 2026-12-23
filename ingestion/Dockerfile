# DataPulse – image d'ingestion : producteur Kafka (A6) + téléchargement batch (A4, A5).
# Le contexte de construction est la racine du dépôt (voir docker-compose.yml).
FROM python:3.11-slim

WORKDIR /app
COPY ingestion/requirements.txt ingestion/requirements.txt
RUN pip install --no-cache-dir -r ingestion/requirements.txt
COPY common/ common/
COPY ingestion/ ingestion/

# Utilisateur sans privilèges
RUN useradd --create-home --uid 1000 datapulse && mkdir -p /data && chown datapulse /data
USER datapulse

ENV PYTHONUNBUFFERED=1
CMD ["python", "-m", "ingestion.producer"]
