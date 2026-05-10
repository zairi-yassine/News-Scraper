import requests
from bs4 import BeautifulSoup
from datetime import datetime

def scrape():
    articles = []
    
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
    }
    
    response = requests.get("https://edition.cnn.com/business", headers=headers, timeout=10)
    soup = BeautifulSoup(response.text, "lxml")
    
    # Find article links - look for URLs containing year patterns or article structure
    links = soup.find_all("a", href=True)
    article_links = []
    for a in links:
        href = a.get("href", "")
        # Match article patterns: /YYYY/MM/DD/ or /videos/ or /article/ patterns
        if "/202" in href or "/videos/" in href or "/article/" in href or "/us/" in href or "/world/" in href:
            if href not in [x.get("href") for x in article_links]:  # deduplicate
                article_links.append(a)
    
    for link in article_links:  # Limit to 10 articles
        href = link["href"]
        if href.startswith("/"):
            url = "https://edition.cnn.com" + href
        elif not href.startswith("http"):
            continue
        else:
            url = href
        
        try:
            article_response = requests.get(url, headers=headers, timeout=10)
            article_soup = BeautifulSoup(article_response.text, "lxml")
            
            # Extract article data
            h1 = article_soup.find("h1")
            
            # Get date
            time_tag = article_soup.find("time")
            date_str = time_tag.get("datetime", "") if time_tag else ""
            
            # Get author
            author_tag = article_soup.find("span", class_="byline__name")
            author = author_tag.text.strip() if author_tag else "CNN"
            
            # Get content
            content = ""
            article_body = article_soup.find("div", class_="article__content")
            if article_body:
                paragraphs = article_body.find_all("p")
                content = " ".join([p.text.strip() for p in paragraphs])
            
            # Skip articles without sufficient content
            if not content or len(content) < 100:
                continue
            
            articles.append({
                "titre": h1.text.strip() if h1 else "",
                "auteur": author,
                "date_publication": date_str,
                "categorie": "business",
                "contenu": content,
                "source": "cnn",
                "url": url,
                "scraped_at": datetime.utcnow().isoformat()
            })
        except Exception as e:
            print(f"Error scraping {url}: {e}")
            continue
    
    return articles
