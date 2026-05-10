#!/usr/bin/env python3
"""
Kafka Streaming Producer
Envoie les articles en temps réel vers Kafka topic 'news-articles'
"""

from kafka import KafkaProducer
import json
import sys
import os
from datetime import datetime, date

# Custom JSON encoder for datetime
def json_serializer(obj):
    """JSON serializer for objects not serializable by default json code"""
    if isinstance(obj, (datetime, date)):
        return obj.isoformat()
    raise TypeError(f"Type {type(obj)} not serializable")

# Add parent directory to path for imports
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from scrapers.hespress import scrape as scrape_hespress
from scrapers.aljazera import scrape as scrape_aljazeera
from scrapers.bbc import scrape as scrape_bbc
from scrapers.cnn import scrape as scrape_cnn

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = ["kafka:9092"]  # Docker internal network
TOPIC = "news-articles"

def create_producer():
    """Create and return Kafka producer"""
    try:
        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            api_version=(2, 5, 0),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False, default=json_serializer).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks=0,  
            retries=0,
            max_block_ms=5000,
            metadata_max_age_ms=10000
        )
        print(f"✅ Connected to Kafka at {KAFKA_BOOTSTRAP_SERVERS}")
        return producer
    except Exception as e:
        print(f"❌ Failed to connect to Kafka: {e}")
        raise

def scrape_and_send(producer, source_name, scrape_func):
    """Scrape articles from a source and send to Kafka"""
    print(f"\n🔍 Scraping {source_name}...")
    
    try:
        articles = scrape_func()
        print(f"📰 Found {len(articles)} articles from {source_name}")
        
        for i, article in enumerate(articles):
            # Add source if not present
            if "source" not in article:
                article["source"] = source_name.lower()
            
            # Send to Kafka (fire and forget)
            key = article.get("source", "unknown")
            producer.send(TOPIC, key=key, value=article)
            
            if i < 3:  # Print first 3 confirmations only
                print(f"  ✅ Sent: {article['titre'][:50]}...")
        
        # Flush to ensure all messages are sent
        producer.flush()
        print(f"  📤 Sent {len(articles)} articles to Kafka")
        
        return len(articles)
        
    except Exception as e:
        print(f"  ❌ Error with {source_name}: {e}")
        return 0

def main():
    """Main streaming producer"""
    print("=" * 60)
    print("📡 KAFKA STREAMING PRODUCER")
    print("=" * 60)
    
    # Create producer
    producer = create_producer()
    
    # Define scrapers
    scrapers = [
        ("hespress", scrape_hespress),
        ("aljazeera", scrape_aljazeera),
        ("bbc", scrape_bbc),
        ("cnn", scrape_cnn),
    ]
    
    total_sent = 0
    
    # Scrape and send each source
    for source_name, scrape_func in scrapers:
        count = scrape_and_send(producer, source_name, scrape_func)
        total_sent += count
    
    # Ensure all messages are sent
    producer.flush()
    producer.close()
    
    print(f"\n" + "=" * 60)
    print(f"📊 SUMMARY: Sent {total_sent} articles to Kafka topic '{TOPIC}'")
    print("=" * 60)

if __name__ == "__main__":
    main()
