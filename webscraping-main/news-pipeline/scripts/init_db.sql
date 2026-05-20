-- Create the news_analytics database for Power BI
-- This runs as part of PostgreSQL initdb when the container first starts

-- Check if database exists and create it
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_database WHERE datname = 'news_analytics') THEN
        PERFORM pg_catalog.pg_create_database('news_analytics');
        RAISE NOTICE 'Database news_analytics created';
    ELSE
        RAISE NOTICE 'Database news_analytics already exists';
    END IF;
END
$$;

-- Connect to the analytics database and create tables
\c news_analytics

-- Grant access to the airflow user
GRANT ALL PRIVILEGES ON DATABASE news_analytics TO airflow;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO airflow;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT ALL ON TABLES TO airflow;

-- Gold Table 1: articles per day
CREATE TABLE IF NOT EXISTS articles_per_day (
    date DATE NOT NULL,
    source TEXT NOT NULL,
    count BIGINT NOT NULL,
    PRIMARY KEY (date, source)
);

-- Gold Table 2: articles per source (overall summary)
CREATE TABLE IF NOT EXISTS articles_per_source (
    source TEXT NOT NULL PRIMARY KEY,
    total_articles BIGINT NOT NULL,
    avg_word_count DOUBLE PRECISION,
    latest_scraped_at TIMESTAMP WITH TIME ZONE
);

-- Gold Table 3: articles per category
CREATE TABLE IF NOT EXISTS articles_per_category (
    category TEXT NOT NULL,
    source TEXT NOT NULL,
    date DATE NOT NULL,
    count BIGINT NOT NULL,
    PRIMARY KEY (category, source, date)
);

-- Gold Table 4: top keywords per day
CREATE TABLE IF NOT EXISTS top_keywords (
    keyword TEXT NOT NULL,
    date DATE NOT NULL,
    count BIGINT NOT NULL,
    PRIMARY KEY (keyword, date)
);