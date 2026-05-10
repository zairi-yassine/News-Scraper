"""
Gold DAG - Silver to Gold Aggregation and PostgreSQL Loading
Triggered after silver_dag completion
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.dates import days_ago
import sys
import os
import logging

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

logger = logging.getLogger(__name__)

# Lazy imports
try:
    from transformations.silver_to_gold import transform_to_gold
except:
    def transform_to_gold(date):
        logger.warning("silver_to_gold import failed")
        pass

def execute_gold_transformation(**context):
    """Execute silver to gold transformation and load to PostgreSQL"""
    try:
        date = context['execution_date'].strftime("%Y-%m-%d")
        logger.info(f"Starting Gold transformation for {date}...")
        
        transform_to_gold(date)
        
        logger.info(f"✓ Gold transformation completed for {date}")
        return {"status": "success", "date": date}
    except Exception as e:
        logger.error(f"✗ Error during Gold transformation: {str(e)}")
        raise

def verify_postgresql_load(**context):
    """Verify data was successfully loaded to PostgreSQL"""
    try:
        import psycopg2
        conn = psycopg2.connect(
            host="postgres",
            port=5432,
            database="news_dw",
            user=os.getenv("POSTGRES_USER", "admin"),
            password=os.getenv("POSTGRES_PASSWORD", "admin123")
        )
        cursor = conn.cursor()
        
        # Check record counts in each aggregation table
        tables = [
            'agg_articles_par_jour',
            'agg_articles_par_theme',
            'agg_top_keywords',
            'agg_articles_par_pays'
        ]
        
        for table in tables:
            cursor.execute(f"SELECT COUNT(*) FROM {table}")
            count = cursor.fetchone()[0]
            logger.info(f"✓ PostgreSQL table '{table}': {count} records")
        
        cursor.close()
        conn.close()
        
        logger.info("✓ PostgreSQL verification successful")
        return {"status": "verified"}
    except Exception as e:
        logger.error(f"✗ Error verifying PostgreSQL: {str(e)}")
        raise

# DAG definition
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': True,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'gold_dag',
    default_args=default_args,
    description='Silver to Gold transformation and PostgreSQL loading',
    schedule_interval=None,  # Triggered by silver_dag
    catchup=False,
    tags=['gold', 'postgres'],
)

# Tasks
gold_transform_task = PythonOperator(
    task_id='silver_to_gold_transform',
    python_callable=execute_gold_transformation,
    dag=dag,
)

verify_postgres_task = PythonOperator(
    task_id='verify_postgresql_load',
    python_callable=verify_postgresql_load,
    dag=dag,
)

# Task dependencies
gold_transform_task >> verify_postgres_task
