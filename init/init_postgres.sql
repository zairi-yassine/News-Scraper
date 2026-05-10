-- Table principale des articles
CREATE TABLE IF NOT EXISTS fact_articles (
    id              SERIAL PRIMARY KEY,
    titre           TEXT NOT NULL,
    auteur          TEXT,
    date_pub        DATE NOT NULL,
    categorie       TEXT,
    source          TEXT NOT NULL,
    url             TEXT UNIQUE NOT NULL,
    langue          TEXT,
    nb_mots         INT,
    scraped_at      TIMESTAMP DEFAULT NOW()
);

-- Articles agrégés par jour et par source
CREATE TABLE IF NOT EXISTS agg_articles_par_jour (
    date            DATE NOT NULL,
    source          TEXT NOT NULL,
    nb_articles     INT,
    PRIMARY KEY (date, source)
);

-- Articles agrégés par thème/catégorie
CREATE TABLE IF NOT EXISTS agg_articles_par_theme (
    date            DATE NOT NULL,
    categorie       TEXT NOT NULL,
    nb_articles     INT,
    PRIMARY KEY (date, categorie)
);

-- Articles agrégés par pays
CREATE TABLE IF NOT EXISTS agg_articles_par_pays (
    date            DATE NOT NULL,
    pays            TEXT NOT NULL,
    nb_articles     INT,
    PRIMARY KEY (date, pays)
);

-- Top mots-clés par jour
CREATE TABLE IF NOT EXISTS agg_top_keywords (
    date            DATE NOT NULL,
    keyword         TEXT NOT NULL,
    frequence       INT,
    source          TEXT,
    PRIMARY KEY (date, keyword, source)
);