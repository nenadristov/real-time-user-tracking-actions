-- Hourly Search Analytics
CREATE TABLE IF NOT EXISTS hourly_search_metrics (
    date DATE,
    hour INTEGER,
    total_searches INTEGER,
    successful_searches INTEGER,
    avg_latency_ms FLOAT,
    unique_users INTEGER,
    popular_search_terms JSONB,
    avg_results_count FLOAT,
    click_through_rate FLOAT,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (date, hour)
);

-- Content Performance Metrics
CREATE TABLE IF NOT EXISTS content_engagement_metrics (
    date DATE,
    content_id VARCHAR(50),
    content_type VARCHAR(20),
    content_name VARCHAR(255),
    total_engagements INTEGER,
    unique_users INTEGER,
    playlist_additions INTEGER,
    shares INTEGER,
    avg_session_position FLOAT,
    genre VARCHAR(50),
    artist VARCHAR(255),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (date, content_id)
);

-- Geographic Engagement Distribution
CREATE TABLE IF NOT EXISTS geographic_metrics (
    date DATE,
    location VARCHAR(100),
    total_users INTEGER,
    total_sessions INTEGER,
    avg_session_duration_minutes FLOAT,
    most_popular_genre VARCHAR(50),
    most_common_device VARCHAR(50),
    network_distribution JSONB,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (date, location)
);

-- Create indexes for better query performance
CREATE INDEX idx_user_metrics_date ON user_daily_metrics(date);
CREATE INDEX idx_search_metrics_date ON hourly_search_metrics(date);
CREATE INDEX idx_content_date ON content_engagement_metrics(date);
CREATE INDEX idx_geo_date ON geographic_metrics(date);
