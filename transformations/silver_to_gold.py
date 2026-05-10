import boto3
import pandas as pd
import psycopg2
from datetime import datetime
from collections import Counter
import re
import os
import logging

logger = logging.getLogger(__name__)

def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url="http://minio:9000",
        aws_access_key_id="admin",
        aws_secret_access_key="password123"
    )

def get_db_connection():
    return psycopg2.connect(
        host="postgres",
        port=5432,
        database="news_dw",
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD", "password123")
    )

def read_silver_parquet(s3_client, source, date):
    """Read parquet file from silver bucket"""
    key = f"source={source}/date={date}/articles.parquet"
    try:
        obj = s3_client.get_object(Bucket="silver", Key=key)
        # Read content into buffer first (S3 Body doesn't support seek)
        import io
        buffer = io.BytesIO(obj['Body'].read())
        df = pd.read_parquet(buffer)
        return df
    except Exception as e:
        logger.warning(f"Error reading {key}: {e}")
        return pd.DataFrame()

def extract_keywords(text, top_n=10):
    """Extract top keywords from text"""
    if not text:
        return []
    # Simple keyword extraction - remove common words
    words = re.findall(r'\b[a-zA-Z]{4,}\b', text.lower())
    stop_words = {'this', 'that', 'with', 'from', 'have', 'been', 'will', 'their', 'what', 'about'}
    words = [w for w in words if w not in stop_words]
    counter = Counter(words)
    return counter.most_common(top_n)

def aggregate_by_source(df, date):
    """Count articles per source per day"""
    agg = df.groupby('source').size().reset_index(name='nb_articles')
    agg['date'] = date
    return agg[['date', 'source', 'nb_articles']]

def aggregate_by_category(df, date):
    """Count articles per category per day"""
    agg = df.groupby('categorie').size().reset_index(name='nb_articles')
    agg['date'] = date
    return agg[['date', 'categorie', 'nb_articles']]

def aggregate_top_keywords(df, date):
    """Extract top keywords per day"""
    all_keywords = []
    for _, row in df.iterrows():
        keywords = extract_keywords(row['contenu'], top_n=5)
        for keyword, freq in keywords:
            all_keywords.append({
                'date': date,
                'keyword': keyword,
                'frequence': freq,
                'source': row['source']
            })
    
    # Aggregate by keyword and source
    kw_df = pd.DataFrame(all_keywords)
    if not kw_df.empty:
        agg = kw_df.groupby(['date', 'keyword', 'source'])['frequence'].sum().reset_index()
        return agg.nlargest(50, 'frequence')  # Top 50 keywords
    return pd.DataFrame()

def aggregate_by_country(df, date):
    """Count articles per country (based on source mapping)"""
    # Map sources to countries
    country_map = {
        'hespress': 'Morocco',
        'aljazeera': 'Qatar',
        'bbc': 'UK',
        'cnn': 'USA'
    }
    df['pays'] = df['source'].map(country_map)
    agg = df.groupby('pays').size().reset_index(name='nb_articles')
    agg['date'] = date
    return agg[['date', 'pays', 'nb_articles']]

def save_to_gold(s3_client, df, name, date):
    """Save aggregated data to gold bucket"""
    if df.empty:
        return
    
    parquet_buffer = df.to_parquet(index=False)
    key = f"aggregations/{name}/date={date}/{name}.parquet"
    
    s3_client.put_object(
        Bucket="gold",
        Key=key,
        Body=parquet_buffer
    )
    logger.info(f"Saved {len(df)} rows to gold/{key}")

def load_to_postgres(df, table_name, conn):
    """Load aggregated data to PostgreSQL with idempotent inserts"""
    if df.empty:
        logger.warning(f"Empty dataframe for {table_name}, skipping load")
        return
    
    cursor = conn.cursor()
    loaded_count = 0
    
    try:
        # Insert data with ON CONFLICT handling
        for _, row in df.iterrows():
            if table_name == 'agg_articles_par_jour':
                cursor.execute(
                    """INSERT INTO agg_articles_par_jour (date, source, nb_articles) 
                       VALUES (%s, %s, %s) 
                       ON CONFLICT (date, source) DO UPDATE SET nb_articles = EXCLUDED.nb_articles""",
                    (row['date'], row['source'], row['nb_articles'])
                )
                loaded_count += 1
            elif table_name == 'agg_articles_par_theme':
                cursor.execute(
                    """INSERT INTO agg_articles_par_theme (date, categorie, nb_articles) 
                       VALUES (%s, %s, %s) 
                       ON CONFLICT (date, categorie) DO UPDATE SET nb_articles = EXCLUDED.nb_articles""",
                    (row['date'], row['categorie'], row['nb_articles'])
                )
                loaded_count += 1
            elif table_name == 'agg_top_keywords':
                cursor.execute(
                    """INSERT INTO agg_top_keywords (date, keyword, frequence, source) 
                       VALUES (%s, %s, %s, %s) 
                       ON CONFLICT (date, keyword, source) DO UPDATE SET frequence = EXCLUDED.frequence""",
                    (row['date'], row['keyword'], row['frequence'], row['source'])
                )
                loaded_count += 1
            elif table_name == 'agg_articles_par_pays':
                cursor.execute(
                    """INSERT INTO agg_articles_par_pays (date, pays, nb_articles) 
                       VALUES (%s, %s, %s) 
                       ON CONFLICT (date, pays) DO UPDATE SET nb_articles = EXCLUDED.nb_articles""",
                    (row['date'], row['pays'], row['nb_articles'])
                )
                loaded_count += 1
        
        conn.commit()
        logger.info(f"✓ Loaded {loaded_count} rows to PostgreSQL table: {table_name}")
    except Exception as e:
        conn.rollback()
        logger.error(f"✗ Error loading to {table_name}: {e}")
        raise
    finally:
        cursor.close()

def transform_to_gold(date):
    """Transform silver data to gold aggregations and load to PostgreSQL"""
    logger.info(f"Starting Gold transformation for {date}...")
    s3_client = get_s3_client()
    sources = ["hespress", "aljazeera", "bbc", "cnn"]
    
    # Ensure gold bucket exists
    try:
        s3_client.head_bucket(Bucket="gold")
    except:
        s3_client.create_bucket(Bucket="gold")
        logger.info("Created gold bucket")
    
    # Read all silver data
    all_dfs = []
    for source in sources:
        df = read_silver_parquet(s3_client, source, date)
        if not df.empty:
            all_dfs.append(df)
    
    if not all_dfs:
        logger.warning("No data found in silver bucket")
        return
    
    # Combine all sources
    combined_df = pd.concat(all_dfs, ignore_index=True)
    logger.info(f"Processing {len(combined_df)} articles for Gold transformation")
    
    # Create aggregations
    agg_source = aggregate_by_source(combined_df, date)
    agg_category = aggregate_by_category(combined_df, date)
    agg_keywords = aggregate_top_keywords(combined_df, date)
    agg_country = aggregate_by_country(combined_df, date)
    
    # Save to gold bucket
    save_to_gold(s3_client, agg_source, "articles_par_jour", date)
    save_to_gold(s3_client, agg_category, "articles_par_theme", date)
    save_to_gold(s3_client, agg_keywords, "top_keywords", date)
    save_to_gold(s3_client, agg_country, "articles_par_pays", date)
    
    # Load to PostgreSQL
    try:
        conn = get_db_connection()
        load_to_postgres(agg_source, "agg_articles_par_jour", conn)
        load_to_postgres(agg_category, "agg_articles_par_theme", conn)
        load_to_postgres(agg_keywords, "agg_top_keywords", conn)
        load_to_postgres(agg_country, "agg_articles_par_pays", conn)
        conn.close()
        logger.info("\n=== Gold transformation completed successfully ===")
    except Exception as e:
        logger.error(f"✗ Error loading to PostgreSQL: {e}")
        raise

if __name__ == "__main__":
    date = datetime.utcnow().strftime("%Y-%m-%d")
    logger.info(f"Processing data for {date}")
    transform_to_gold(date)
