from kafka import KafkaConsumer
import json, boto3
from datetime import datetime

consumer = KafkaConsumer(
    "news-articles",
    bootstrap_servers="localhost:9092",
    auto_offset_reset='earliest',  
    group_id='news-consumer-group',  
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="admin",
    aws_secret_access_key="password123"
)

for message in consumer:
    article = message.value
    source = article["source"]
    date = datetime.utcnow().strftime("%Y-%m-%d")
    key = f"source={source}/date={date}/{article['scraped_at']}.json"
    
    s3.put_object(
        Bucket="bronze",
        Key=key,
        Body=json.dumps(article, ensure_ascii=False).encode("utf-8")
    )
    print(f"Saved to MinIO: {article['titre'][:50]}")