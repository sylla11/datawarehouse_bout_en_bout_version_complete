# ===========================================
# Dockerfile - ETL Data Vault 2.0
# ===========================================
# Image de base avec Python optimisé
FROM python:3.11-slim

# Métadonnées
LABEL maintainer="sylla"
LABEL description="ETL Data Vault 2.0 Container"
LABEL version="2.0"

# Installation des dépendances système pour PostgreSQL
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        gcc \
        libpq-dev \
        python3-dev \
        build-essential \
        && rm -rf /var/lib/apt/lists/*

# Création du répertoire de travail
WORKDIR /usr/src

# Installation des packages Python
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir \
        pandas==2.1.1 \
        numpy==1.26.0 \
        psycopg2-binary==2.9.9

# Volumes pour données et logs
VOLUME ["/usr/src/daily_data", "/usr/src/processed_files"]

# Commande par défaut (garde le conteneur actif)
CMD ["tail", "-f", "/dev/null"]