mkdir -p scrapers # Data sources: hespress, akhbarona, aljazera, bbc
mkdir -p ingestion # batch_producer (scraper → MinIO), stream_producer (scraper → Kafka)
mkdir -p datalake/bronze # raw JSON as scraped
mkdir -p datalake/silver # cleaned + normalized
mkdir -p datalake/gold # aggregated analytics
mkdir -p transformations # bronze_to_silver, silver_to_gold
mkdir -p warehouse # Data warehouse schema + SQL scripts
mkdir -p orchestration #Airflow 
mkdir -p quality
mkdir -p dashboards # Visualisation
mkdir -p governance

touch scrapers/hespress.py 
touch scrapers/akhbarona.py
touch scrapers/aljazera.py
touch scrapers/bbc.py

touch ingestion/batch_producer.py  #scraper → MinIO (Bronze)
touch ingestion/stream_producer.py # scraper → Kafka topic

touch transformations/bronze_to_silver.py  # strip HTML, normalize, detect lang
touch transformations/silver_to_gold.py  # trends, counts, top keywords

touch warehouse/shema.sql   # fact_articles, dim_source, dim_date…

touch orchestration/batch_dag.py # Airflow: hourly scrape → Bronze
touch orchestration/silver_dag.py # Airflow: Bronze → Silver
touch orchestration/gold_dag.py  # Airflow: Silver → Gold → DWH

touch quality/cheks.py  # check for missing fields, language detection, duplicates

touch governance/catalog.md  # table/field documentation + lineage

touch dashboards/superset_config.json  #  Dash for visualizations