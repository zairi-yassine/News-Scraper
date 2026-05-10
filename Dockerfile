FROM python:3.14-slim

WORKDIR /app

# Installer les dépendances système nécessaires
RUN apt-get update && apt-get install -y \
    gcc \
    libpq-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Installer uv
RUN pip install uv

# Copier les fichiers de dépendances
COPY pyproject.toml uv.lock ./

# Copier le code source
COPY main.py ./
COPY ingestion/ ./ingestion/
COPY scrapers/ ./scrapers/
COPY transformations/ ./transformations/
COPY quality/ ./quality/

# Installer les dépendances avec uv
RUN uv pip install --system -e .

# Commande par défaut
CMD ["python", "main.py"]






