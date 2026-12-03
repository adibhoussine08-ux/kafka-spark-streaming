CREATE TABLE IF NOT EXISTS page_view_metrics (
    id SERIAL PRIMARY KEY,
    window_start TIMESTAMP WITH TIME ZONE,
    window_end TIMESTAMP WITH TIME ZONE,
    page VARCHAR(100),
    country VARCHAR(10),
    device VARCHAR(20),
    view_count BIGINT,
    unique_users BIGINT,
    unique_sessions BIGINT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS revenue_metrics (
    id SERIAL PRIMARY KEY,
    window_start TIMESTAMP WITH TIME ZONE,
    window_end TIMESTAMP WITH TIME ZONE,
    category VARCHAR(100),
    country VARCHAR(10),
    total_revenue FLOAT,
    order_count BIGINT,
    avg_order_value FLOAT,
    units_sold BIGINT,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE INDEX idx_pvm_window ON page_view_metrics(window_start);
CREATE INDEX idx_rm_window ON revenue_metrics(window_start);
CREATE INDEX idx_rm_category ON revenue_metrics(category);
