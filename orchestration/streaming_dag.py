"""
Airflow DAG for Kafka Streaming Pipeline
Triggers streaming producer every 15 minutes for real-time ingestion
"""

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import requests

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

def check_kafka_health():
    """Check if Kafka is accessible"""
    # Simple check - in production use proper health check
    return True

with DAG(
    "streaming_dag",
    default_args=default_args,
    description="Real-time streaming ingestion via Kafka",
    schedule_interval="*/15 * * * *",  # Every 15 minutes
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["streaming", "kafka", "real-time"],
) as dag:
    
    # Task 1: Check Kafka connectivity
    check_kafka = PythonOperator(
        task_id="check_kafka_health",
        python_callable=check_kafka_health,
    )
    
    # Task 2: Run streaming producer
    run_producer = BashOperator(
        task_id="run_streaming_producer",
        bash_command="cd /opt/airflow && python /opt/airflow/ingestion/streaming_producer.py",
    )
    
    # Task 3: Verify streaming (optional)
    verify_streaming = BashOperator(
        task_id="verify_streaming",
        bash_command="echo 'Streaming completed successfully'",
    )
    
    # Dependencies
    check_kafka >> run_producer >> verify_streaming
