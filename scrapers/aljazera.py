import requests
from bs4 import BeautifulSoup
from datetime import datetime

def scrape():
    articles = []
    
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
    }
    
    response = requests.get("https://www.aljazeera.com/europe/", headers=headers, timeout=10)
    soup = BeautifulSoup(response.text, "lxml")
    
    # Find article links
    links = soup.find_all("a", href=True)
    article_links = [a for a in links if "/news/" in a.get("href", "") and a.get("href", "").startswith("/")]
    
    for link in article_links:
        try:
            href = link["href"]
            url = "https://www.aljazeera.com" + href
            
            article_response = requests.get(url, headers=headers, timeout=10)
            article_soup = BeautifulSoup(article_response.text, "lxml")
            
            h1 = article_soup.find("h1")
            if not h1:
                continue
            
            time_tag = article_soup.find("time")
            author_tag = article_soup.find("a", {"rel": "author"})
            
            article_body = article_soup.find("article")
            content = ""
            if article_body:
                paragraphs = article_body.find_all("p")
                content = " ".join([p.text.strip() for p in paragraphs])
            
            if not content or len(content) < 100:
                continue
            
            articles.append({
                "titre": h1.text.strip(),
                "auteur": author_tag.text.strip() if author_tag else "Al Jazeera",
                "date_publication": time_tag.get("datetime", datetime.utcnow().isoformat()) if time_tag else datetime.utcnow().isoformat(),
                "categorie": "News",
                "contenu": content,
                "source": "aljazeera",
                "url": url,
                "scraped_at": datetime.utcnow().isoformat()
            })
        except Exception as e:
            continue
    
    return articles
