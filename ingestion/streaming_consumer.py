#!/usr/bin/env python3
"""
Kafka Streaming Consumer
Consomme les articles du topic 'news-articles' et les stocke dans MinIO (Bronze)
"""

from kafka import KafkaConsumer
import json
import boto3
from datetime import datetime
import os
import signal
import sys

# Configuration
KAFKA_BOOTSTRAP_SERVERS = ["kafka:9092"]  # Docker internal network
TOPIC = "news-articles"
CONSUMER_GROUP = "news-streaming-consumer"

# S3/MinIO client
s3 = boto3.client(
    "s3",
    endpoint_url="http://minio:9000",
    aws_access_key_id="admin",
    aws_secret_access_key="password123"
)

# Ensure bronze bucket exists
try:
    s3.head_bucket(Bucket="bronze")
except:
    s3.create_bucket(Bucket="bronze")
    print("✅ Created bronze bucket")

# Global flag for graceful shutdown
running = True

def signal_handler(sig, frame):
    """Handle shutdown signal"""
    global running
    print("\n🛑 Shutting down consumer...")
    running = False
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)
signal.signal(signal.SIGTERM, signal_handler)

def create_consumer():
    """Create and configure Kafka consumer"""
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            api_version=(2, 5, 0),  # Specify API version for compatibility
            group_id=CONSUMER_GROUP,
            auto_offset_reset='earliest',  # Start from beginning if no commit
            enable_auto_commit=True,
            auto_commit_interval_ms=5000,  # Commit every 5 seconds
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
            session_timeout_ms=30000,
            heartbeat_interval_ms=10000,
            request_timeout_ms=35000  # Must be > session_timeout
        )
        print(f"✅ Connected to Kafka topic '{TOPIC}'")
        return consumer
    except Exception as e:
        print(f"❌ Failed to create consumer: {e}")
        raise

def save_to_minio(article):
    """Save article to MinIO bronze bucket"""
    try:
        source = article.get("source", "unknown")
        date = datetime.utcnow().strftime("%Y-%m-%d")
        timestamp = datetime.utcnow().strftime("%H%M%S%f")
        
        # Create unique key
        key = f"streaming/source={source}/date={date}/{timestamp}.json"
        
        # Save to MinIO
        s3.put_object(
            Bucket="bronze",
            Key=key,
            Body=json.dumps(article, ensure_ascii=False, indent=2).encode("utf-8"),
            ContentType="application/json"
        )
        
        return key
    except Exception as e:
        print(f"  ❌ Error saving to MinIO: {e}")
        raise

def main():
    """Main consumer loop"""
    print("=" * 60)
    print("📡 KAFKA STREAMING CONSUMER")
    print("=" * 60)
    print(f"Topic: {TOPIC}")
    print(f"Group: {CONSUMER_GROUP}")
    print(f"Output: MinIO bronze bucket")
    print("-" * 60)
    print("Waiting for messages... (Ctrl+C to stop)")
    print("=" * 60)
    
    consumer = create_consumer()
    
    message_count = 0
    
    try:
        for message in consumer:
            if not running:
                break
            
            article = message.value
            source = message.key or article.get("source", "unknown")
            
            # Save to MinIO
            key = save_to_minio(article)
            
            message_count += 1
            
            # Print progress
            print(f"📥 [{message_count}] {source}: {article.get('titre', 'No title')[:50]}...")
            print(f"   💾 Saved to: {key}")
            print(f"   📍 Partition: {message.partition}, Offset: {message.offset}")
            
    except KeyboardInterrupt:
        print("\n🛑 Consumer stopped by user")
    finally:
        consumer.close()
        print(f"\n📊 Total messages processed: {message_count}")
        print("👋 Goodbye!")

if __name__ == "__main__":
    main()
