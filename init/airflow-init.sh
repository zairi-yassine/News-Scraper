#!/bin/bash
set -e

echo "Initializing Airflow database..."
airflow db migrate

echo "Creating admin user..."
airflow users create \
  --username admin \
  --password admin123 \
  --firstname Admin \
  --lastname Admin \
  --role Admin \
  --email admin@news.com || echo "User already exists"

echo "Starting Airflow webserver..."
airflow webserver --port 8080 &

echo "Starting Airflow scheduler..."
exec airflow scheduler
