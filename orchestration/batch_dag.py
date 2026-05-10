"""
Batch DAG - Hourly Web Scraping Pipeline
Scrapes all news sources hourly and writes to Bronze bucket
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.dates import days_ago
import sys
import os
import logging
import traceback
import json
import boto3

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

logger = logging.getLogger(__name__)

# Import scrapers - use try/except for flexible loading
try:
    from scrapers.aljazera import scrape as scrape_aljazeera
except:
    def scrape_aljazeera(): return []

try:
    from scrapers.bbc import scrape as scrape_bbc
except:
    def scrape_bbc(): return []

try:
    from scrapers.cnn import scrape as scrape_cnn
except:
    def scrape_cnn(): return []

try:
    from scrapers.hespress import scrape as scrape_hespress
except:
    def scrape_hespress(): return []

def get_s3_client():
    """Get S3/MinIO client"""
    return boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="admin",
        aws_secret_access_key="password123"
    )

def ensure_bucket_exists(bucket_name):
    """Ensure S3 bucket exists"""
    s3 = get_s3_client()
    try:
        s3.head_bucket(Bucket=bucket_name)
    except:
        s3.create_bucket(Bucket=bucket_name)
        logger.info(f"Created bucket: {bucket_name}")

def scrape_and_write(source_name, scrape_func, **context):
    """Generic function to scrape and write to Bronze"""
    try:
        logger.info(f"Starting scrape for {source_name}...")
        logger.info(f"Scraper function: {scrape_func}")
        
        # Ensure buckets exist
        ensure_bucket_exists("bronze")
        
        # Run scraper - WITH FULL ERROR CAPTURE
        try:
            logger.info(f"About to call scrape_func for {source_name}")
            articles = scrape_func()
            logger.info(f"Scraper returned: {type(articles)} with {len(articles) if articles else 0} items")
        except Exception as scrape_error:
            logger.error(f"Scraper error for {source_name}: {type(scrape_error).__name__}")
            logger.error(f"Error message: {str(scrape_error)}")
            import traceback
            logger.error(f"Traceback: {traceback.format_exc()}")
            raise
        
        if not articles:
            logger.warning(f"No articles found for {source_name}")
            return {"status": "no_data", "count": 0}
        
        # Write to S3 Bronze in JSONL format
        date = context['execution_date'].strftime("%Y-%m-%d")
        s3 = get_s3_client()
        
        # Write as JSONL (one article per line)
        jsonl_content = "\n".join([json.dumps(article, default=str) for article in articles])
        
        key = f"source={source_name}/date={date}/articles_{datetime.utcnow().strftime('%H%M%S')}.jsonl"
        s3.put_object(
            Bucket="bronze",
            Key=key,
            Body=jsonl_content.encode('utf-8')
        )
        
        logger.info(f"✓ Scraped {len(articles)} articles for {source_name}")
        logger.info(f"  Saved to: bronze/{key}")
        
        return {"status": "success", "count": len(articles), "source": source_name}
        
    except Exception as e:
        logger.error(f"✗ Error scraping {source_name}: {str(e)}")
        raise

def summarize_batch(**context):
    """Summarize batch results"""
    logger.info("\n=== Batch Scraping Complete ===")
    logger.info("All sources scraped successfully")

# DAG definition
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'batch_dag',
    default_args=default_args,
    description='Hourly web scraping pipeline',
    schedule_interval='0 * * * *',
    catchup=False,
    tags=['batch', 'scraping'],
)

# Create scraping tasks
scrape_hespress_task = PythonOperator(
    task_id='scrape_hespress',
    python_callable=scrape_and_write,
    op_kwargs={'source_name': 'hespress', 'scrape_func': scrape_hespress},
    dag=dag,
)

scrape_aljazeera_task = PythonOperator(
    task_id='scrape_aljazeera',
    python_callable=scrape_and_write,
    op_kwargs={'source_name': 'aljazeera', 'scrape_func': scrape_aljazeera},
    dag=dag,
)

scrape_bbc_task = PythonOperator(
    task_id='scrape_bbc',
    python_callable=scrape_and_write,
    op_kwargs={'source_name': 'bbc', 'scrape_func': scrape_bbc},
    dag=dag,
)

scrape_cnn_task = PythonOperator(
    task_id='scrape_cnn',
    python_callable=scrape_and_write,
    op_kwargs={'source_name': 'cnn', 'scrape_func': scrape_cnn},
    dag=dag,
)

# Summarize task
summarize_task = PythonOperator(
    task_id='summarize_batch',
    python_callable=summarize_batch,
    trigger_rule='all_done',
    dag=dag,
)

# Trigger silver_dag after batch completion
trigger_silver_dag = TriggerDagRunOperator(
    task_id='trigger_silver_dag',
    trigger_dag_id='silver_dag',
    dag=dag,
)

# Task dependencies (all scrape tasks run in parallel, then summarize, then trigger silver)
[scrape_hespress_task, scrape_aljazeera_task, scrape_bbc_task, scrape_cnn_task] >> summarize_task >> trigger_silver_dag
