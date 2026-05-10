import json
import sys
import time
from pathlib import Path
from kafka import KafkaProducer
from datetime import datetime

# Add parent directory to path
sys.path.append(str(Path(__file__).parent.parent))

from scrapers import hespress, aljazera, bbc, cnn

def create_producer():
    return KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode('utf-8')
    )

def stream_articles(producer, source, scrape_fn):
    try:
        articles = scrape_fn()
        for article in articles:
            producer.send('news-articles', value=article)
            print(f"Sent article from {source}: {article.get('titre', 'No title')[:50]}...")
        producer.flush()
        print(f"Streamed {len(articles)} articles from {source}")
    except Exception as e:
        print(f"Error streaming from {source}: {e}")

if __name__ == "__main__":
    producer = create_producer()
    
    scrapers = {
        "hespress": hespress.scrape,
        "aljazeera": aljazera.scrape,
        "bbc": bbc.scrape,
        "cnn": cnn.scrape,
    }
    
    # Stream articles from all sources
    for source, scrape_fn in scrapers.items():
        stream_articles(producer, source, scrape_fn)
        time.sleep(2)  # Small delay between sources
    
    producer.close()
    print("Streaming completed")
