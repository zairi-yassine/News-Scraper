import json
import boto3
import pandas as pd
from bs4 import BeautifulSoup
from datetime import datetime
import re

# Optional langdetect import
try:
    from langdetect import detect
    LANGDETECT_AVAILABLE = True
except ImportError:
    LANGDETECT_AVAILABLE = False
    detect = None

def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="admin",
        aws_secret_access_key="password123"
    )

def strip_html(text):
    """Remove HTML tags from text"""
    if not text:
        return ""
    soup = BeautifulSoup(text, "lxml")
    return soup.get_text()

def normalize_text(text):
    """Normalize whitespace and encoding"""
    if not text:
        return ""
    # Strip extra whitespace
    text = re.sub(r'\s+', ' ', text).strip()
    return text

def detect_language(text):
    """Detect language of text"""
    if not LANGDETECT_AVAILABLE or not detect:
        return "unknown"
    try:
        return detect(text) if text else "unknown"
    except:
        return "unknown"

def validate_article(article):
    """Check if article has required fields"""
    required = ['titre', 'date_publication', 'contenu', 'url']
    for field in required:
        if not article.get(field) or article[field].strip() == "":
            return False
    return True

def clean_article(article):
    """Clean and transform a single article"""
    # Strip HTML from content
    article['contenu'] = strip_html(article.get('contenu', ''))
    article['titre'] = strip_html(article.get('titre', ''))
    
    # Normalize text
    article['contenu'] = normalize_text(article['contenu'])
    article['titre'] = normalize_text(article['titre'])
    article['auteur'] = normalize_text(article.get('auteur', ''))
    
    # Detect language
    article['langue'] = detect_language(article['contenu'])
    
    # Add word count
    article['nb_mots'] = len(article['contenu'].split()) if article['contenu'] else 0
    
    return article

def read_bronze_files(s3_client, source, date):
    """Read all articles from bronze bucket for a source and date"""
    articles = []
    prefix = f"source={source}/date={date}/"
    
    try:
        response = s3_client.list_objects_v2(Bucket="bronze", Prefix=prefix)
        if 'Contents' not in response:
            print(f"No files found for {source} on {date}")
            return articles
        
        for obj in response['Contents']:
            key = obj['Key']
            file_obj = s3_client.get_object(Bucket="bronze", Key=key)
            content = file_obj['Body'].read().decode('utf-8')
            
            # Handle both JSONL (batch) and JSON (stream) formats
            if key.endswith('.jsonl'):
                # JSONL format - multiple articles per line
                for line in content.strip().split('\n'):
                    if line:
                        articles.append(json.loads(line))
            else:
                # JSON format - single article
                articles.append(json.loads(content))
        
        print(f"Read {len(articles)} articles from {source}")
    except Exception as e:
        print(f"Error reading bronze files: {e}")
    
    return articles

def transform_to_silver(source, date):
    """Transform bronze data to silver"""
    s3_client = get_s3_client()
    
    # Read bronze articles
    articles = read_bronze_files(s3_client, source, date)
    if not articles:
        return
    
    # Clean and validate
    cleaned_articles = []
    seen_urls = set()
    
    for article in articles:
        # Deduplicate by URL
        url = article.get('url', '')
        if url in seen_urls:
            continue
        seen_urls.add(url)
        
        # Clean article
        cleaned = clean_article(article)
        
        # Validate
        if validate_article(cleaned):
            cleaned_articles.append(cleaned)
    
    print(f"Cleaned and validated {len(cleaned_articles)} articles (removed {len(articles) - len(cleaned_articles)} duplicates/invalid)")
    
    if not cleaned_articles:
        return
    
    # Convert to DataFrame and save as Parquet
    df = pd.DataFrame(cleaned_articles)
    
    # Save to silver bucket
    parquet_buffer = df.to_parquet(index=False)
    key = f"source={source}/date={date}/articles.parquet"
    
    s3_client.put_object(
        Bucket="silver",
        Key=key,
        Body=parquet_buffer
    )
    
    print(f"Saved {len(cleaned_articles)} articles to silver/{key}")

if __name__ == "__main__":
    # Process today's data for all sources
    date = datetime.utcnow().strftime("%Y-%m-%d")
    sources = ["hespress", "aljazeera", "bbc", "cnn"]
    
    for source in sources:
        print(f"\n=== Processing {source} ===")
        transform_to_silver(source, date)
