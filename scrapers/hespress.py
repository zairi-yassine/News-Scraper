import requests
from bs4 import BeautifulSoup
from datetime import datetime

def scrape():
    articles = []
    
    headers = {
        'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
    }
    
    # Step 1 : get article links from homepage
    response = requests.get("https://fr.hespress.com/economie", headers=headers, timeout=10)
    soup = BeautifulSoup(response.text, "lxml")
    
    # Step 2 : find article links (inspect the site to find the right selector)
    links = soup.find_all("a", class_="stretched-link")  # ← you find this by inspecting the site
    
    for link in links:
        try:
            url = link.get("href")
            if not url:
                continue
            
            # open each article
            article_response = requests.get(url, headers=headers, timeout=10)
            article_soup = BeautifulSoup(article_response.text, "lxml")
            
            h1 = article_soup.select_one("h1")
            if not h1:
                continue
            
            articles.append({
                "titre": h1.text.strip(),
                "auteur": article_soup.select_one("a[rel='author']").text.strip() if article_soup.select_one("a[rel='author']") else "Hespress",
                "date_publication": article_soup.select_one("span.date-post").text.strip() if article_soup.select_one("span.date-post") else datetime.utcnow().isoformat(),
                "categorie": "",
                "contenu": article_soup.select_one("div.article-content").text.strip() if article_soup.select_one("div.article-content") else "Content unavailable",
                "source": "hespress",
                "url": url,
                "scraped_at": datetime.utcnow().isoformat()
            })
        except Exception as e:
            continue
    
    return articles