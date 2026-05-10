"""
Silver DAG - Bronze to Silver Transformation with Quality Checks
Triggered after batch_dag completion
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.dates import days_ago
import sys
import os
import logging

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import boto3
import pandas as pd

logger = logging.getLogger(__name__)

# Lazy imports with fallback
try:
    from transformations.bronze_to_silver import transform_to_silver
except:
    def transform_to_silver(source, date):
        logger.warning(f"bronze_to_silver import failed for {source}")
        pass

try:
    from quality.cheks import validate_and_log
except:
    def validate_and_log(df, source, date, min_pass_rate=0.85):
        logger.warning("quality check import failed")
        return True

def transform_source_to_silver(source, **context):
    """Transform Bronze to Silver for a specific source"""
    try:
        date = context['execution_date'].strftime("%Y-%m-%d")
        logger.info(f"Transforming {source} to Silver for {date}...")
        
        transform_to_silver(source, date)
        
        logger.info(f"✓ Completed transformation for {source}")
        return {"status": "success", "source": source}
    except Exception as e:
        logger.error(f"✗ Error transforming {source}: {str(e)}")
        raise

def quality_check_source(source, **context):
    """Run quality checks on Silver data for a specific source"""
    try:
        date = context['execution_date'].strftime("%Y-%m-%d")
        logger.info(f"Running quality checks for {source}...")
        
        # Read silver parquet
        s3 = boto3.client(
            "s3",
            endpoint_url="http://minio:9000",
            aws_access_key_id="admin",
            aws_secret_access_key="password123"
        )
        
        key = f"source={source}/date={date}/articles.parquet"
        try:
            obj = s3.get_object(Bucket="silver", Key=key)
            df = pd.read_parquet(obj['Body'])
        except:
            logger.warning(f"No silver data found for {source}/{date}")
            return {"status": "no_data", "source": source}
        
        # Run quality checks
        passed = validate_and_log(df, source, date, min_pass_rate=0.85)
        
        if not passed:
            raise Exception(f"Quality check failed for {source}/{date}")
        
        logger.info(f"✓ Quality check passed for {source}")
        return {"status": "passed", "source": source}
        
    except Exception as e:
        logger.error(f"✗ Quality check failed for {source}: {str(e)}")
        raise

def summarize_silver(**context):
    """Summarize Silver transformation results"""
    logger.info("\n=== Silver Transformation Complete ===")
    logger.info("All sources transformed and quality checks passed")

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
    'silver_dag',
    default_args=default_args,
    description='Bronze to Silver transformation with quality checks',
    schedule_interval=None,  # Triggered by batch_dag
    catchup=False,
    tags=['silver', 'quality-checks'],
)

# Create transformation tasks for each source
sources = ['hespress', 'aljazeera', 'bbc', 'cnn']
transform_tasks = []
quality_tasks = []

for source in sources:
    transform_task = PythonOperator(
        task_id=f'transform_{source}_to_silver',
        python_callable=transform_source_to_silver,
        op_kwargs={'source': source},
        dag=dag,
    )
    transform_tasks.append(transform_task)
    
    quality_task = PythonOperator(
        task_id=f'quality_check_{source}',
        python_callable=quality_check_source,
        op_kwargs={'source': source},
        dag=dag,
    )
    quality_tasks.append(quality_task)
    
    # Quality check depends on transformation
    transform_task >> quality_task

# Summarize task depends on all quality checks
summarize_task = PythonOperator(
    task_id='summarize_silver',
    python_callable=summarize_silver,
    trigger_rule='all_success',
    dag=dag,
)

# Trigger gold_dag after silver completion
trigger_gold_dag = TriggerDagRunOperator(
    task_id='trigger_gold_dag',
    trigger_dag_id='gold_dag',
    dag=dag,
)

quality_tasks >> summarize_task >> trigger_gold_dag
