#!/bin/bash
# Check what's actually mounted in the Airflow container

cd "/c/Users/Lenovo/Desktop/4IIRS2/webScrapper"

echo "Checking Airflow container filesystem..."
echo ""

echo "Contents of /opt/airflow/:"
docker-compose exec -T airflow ls -la /opt/airflow/ 2>&1 | head -20

echo ""
echo "Looking for scrapers..."
docker-compose exec -T airflow find /opt/airflow -type d -name scrapers 2>&1

echo ""
echo "Checking if scrapers are accessible..."
docker-compose exec -T airflow ls /opt/airflow/dags/../scrapers/ 2>&1

echo ""
echo "Current working directory in container:"
docker-compose exec -T airflow pwd 2>&1

echo ""
echo "Python path test:"
docker-compose exec -T airflow python -c "
import sys
print('Python paths:')
for p in sys.path[:5]:
    print(f'  {p}')
"
