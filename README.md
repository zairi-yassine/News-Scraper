# WebScrapper - Pipeline de Données

## Description

Ce projet est un pipeline complet d'ingestion et de traitement de données web, orchestré avec Apache Airflow et visualisé avec Apache Superset.

## Architecture

Le projet utilise une architecture micro-services orchestrée via Docker Compose :

| Service        | Description                           | Port        |
| -------------- | ------------------------------------- | ----------- |
| **Superset**   | Dashboard et visualisation de données | 8088        |
| **Airflow**    | Orchestration des pipelines (DAGs)    | 8080        |
| **PostgreSQL** | Stockage des données                  | 5432        |
| **Kafka**      | Streaming de données                  | 9092        |
| **MinIO**      | Stockage S3 local                     | 9000 / 9001 |
| **Zookeeper**  | Coordination pour Kafka               | 2181        |

## Structure du Projet

```
.
├── docker-compose.yml      # Orchestration des services
├── Dockerfile              # Image Python pour l'application
├── pyproject.toml          # Dépendances Python
├── main.py                 # Point d'entrée principal
├── init/                   # Scripts d'initialisation PostgreSQL
├── scrapers/              # Scripts de scraping (Scrapy, BeautifulSoup)
├── ingestion/             # Scripts d'ingestion de données
├── orchestration/         # DAGs Airflow
├── transformations/       # Transformation des données
└── quality/              # Tests de qualité des données
```

## Prérequis

- Docker
- Docker Compose

## Installation et Lancement

1. **Cloner le projet** et se placer dans le répertoire

2. **Créer un fichier `.env`** à la racine avec :

```env
POSTGRES_USER=postgres
POSTGRES_PASSWORD=password123
```

3. **Lancer tous les services** :

```bash
docker-compose up -d
```

4. **Attendre l'initialisation** (1-2 minutes pour que tous les services démarrent)

## Accès aux Services

### Apache Superset (Visualisation)

- URL : http://localhost:8088
- Identifiants :
  - Username: `admin`
  - Password: `admin123`

### Apache Airflow (Orchestration)

- URL : http://localhost:8080
- Identifiants :
  - Username: `admin`
  - Password: `admin123`

### PostgreSQL

- Host : `localhost`
- Port : `5432`
- Database : `news_dw`

### MinIO (Stockage S3)

- Console : http://localhost:9001
- API : http://localhost:9000
- Identifiants :
  - Username: `admin`
  - Password: `password123`

## Arrêt des Services

```bash
docker-compose down
```

Pour supprimer aussi les volumes (données) :

```bash
docker-compose down -v
```

## Technologies Utilisées

- **Python 3.14**
- **Apache Airflow 2.8.0** - Orchestration
- **Apache Superset** - Visualisation
- **PostgreSQL 15** - Base de données
- **Apache Kafka** - Streaming
- **MinIO** - Stockage objet S3
- **Scrapy** - Framework de scraping
- **Pandas** - Manipulation de données

## Développement

Pour construire l'image Docker séparément :

```bash
docker build -t webscrapper .
```

Pour voir les logs :

```bash
docker-compose logs -f
```
