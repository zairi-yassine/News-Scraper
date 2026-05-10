import json
import boto3
import sys
from pathlib import Path
from datetime import datetime

# Add parent directory to path
sys.path.append(str(Path(__file__).parent.parent))

from scrapers import hespress, aljazera, bbc, cnn

def upload_to_minio(articles, source):
    s3 = boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="admin",
        aws_secret_access_key="password123"
    )
    
    date = datetime.utcnow().strftime("%Y-%m-%d")
    #building storage path: it is common this way in datalakes, it is easier to query by source and date
    key = f"source={source}/date={date}/articles.jsonl"
    #Convert Articles to JSON Lines Format
    #it goes in a loop to convert each article to a JSON string and then join them with newlines. 
    # This way, we can store multiple articles in a single file while keeping them easily parseable.
    # ensure_ascii=False : Keeps Arabic/French characters readable.
    # "\n".join(...) : Combines all JSON strings into one text blob separated by newline characters.
    body = "\n".join(json.dumps(a, ensure_ascii=False) for a in articles)
    # body.encode("utf-8"): Converts string → bytes, S3 expects binary data.
    s3.put_object(Bucket="bronze", Key=key, Body=body.encode("utf-8"))
    print(f"Uploaded {len(articles)} articles from {source}")

if __name__ == "__main__":
    scrapers = {
        "hespress": hespress.scrape,
        "aljazeera": aljazera.scrape,
        "bbc": bbc.scrape,
        "cnn": cnn.scrape,
    }
    
    for source, scrape_fn in scrapers.items():
        articles = scrape_fn()
        upload_to_minio(articles, source)