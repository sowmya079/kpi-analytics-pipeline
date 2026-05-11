-- models/star_schema.sql
-- Star schema design for the KPI Analytics Platform.
-- Dimensional model following Kimball methodology: one fact table
-- per business process, surrounded by conformed dimensions.
-- All tables created in Snowflake analytics schema.

-- ── DIMENSION: Date ───────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS analytics.dim_date (
    date_key          INT PRIMARY KEY,          -- YYYYMMDD integer surrogate key
    full_date         DATE         NOT NULL,
    day_of_week       VARCHAR(10),
    day_of_month      INT,
    week_of_year      INT,
    month_number      INT,
    month_name        VARCHAR(10),
    quarter           INT,
    fiscal_year       INT,
    fiscal_month      INT,
    is_weekend        BOOLEAN,
    is_holiday        BOOLEAN
)
CLUSTER BY (full_date);


-- ── DIMENSION: Product ────────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS analytics.dim_product (
    product_key       INT PRIMARY KEY,
    product_id        VARCHAR(50) NOT NULL UNIQUE,
    product_name      VARCHAR(200),
    category          VARCHAR(100),
    sub_category      VARCHAR(100),
    unit_cost         FLOAT,
    is_active         BOOLEAN DEFAULT TRUE
);


-- ── DIMENSION: Supplier ───────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS analytics.dim_supplier (
    supplier_key      INT PRIMARY KEY,
    supplier_id       VARCHAR(50) NOT NULL UNIQUE,
    supplier_name     VARCHAR(200),
    region            VARCHAR(50),
    tier              VARCHAR(20),   -- PREFERRED / APPROVED / CONDITIONAL
    on_time_rate_ytd  FLOAT,         -- pre-aggregated for dashboard performance
    is_active         BOOLEAN DEFAULT TRUE
);


-- ── DIMENSION: Cost Center ────────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS analytics.dim_cost_center (
    cost_center_key   INT PRIMARY KEY,
    cost_center_id    VARCHAR(50) NOT NULL UNIQUE,
    cost_center_name  VARCHAR(200),
    department        VARCHAR(100),
    domain            VARCHAR(50),   -- FINANCE / OPERATIONS / SUPPLY_CHAIN
    budget_owner      VARCHAR(100)
);


-- ── FACT TABLE: Transactions ──────────────────────────────────────────────
-- Grain: one row per financial transaction.
-- All FKs reference dimension surrogate keys for join performance.
CREATE TABLE IF NOT EXISTS analytics.fact_transactions (
    transaction_id       VARCHAR(100) NOT NULL,
    date_key             INT          REFERENCES analytics.dim_date(date_key),
    product_key          INT          REFERENCES analytics.dim_product(product_key),
    supplier_key         INT          REFERENCES analytics.dim_supplier(supplier_key),
    cost_center_key      INT          REFERENCES analytics.dim_cost_center(cost_center_key),
    amount               FLOAT,
    amount_flag          VARCHAR(30),
    z_score              FLOAT,
    is_anomaly           BOOLEAN,
    loaded_at            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP
)
CLUSTER BY (date_key, cost_center_key)
PARTITION BY (date_key);


-- ── FACT TABLE: Supply Chain Events ──────────────────────────────────────
-- Grain: one row per delivery event.
CREATE TABLE IF NOT EXISTS analytics.fact_supply_chain_events (
    event_id             VARCHAR(100) NOT NULL,
    date_key             INT          REFERENCES analytics.dim_date(date_key),
    supplier_key         INT          REFERENCES analytics.dim_supplier(supplier_key),
    product_key          INT          REFERENCES analytics.dim_product(product_key),
    delivery_status      VARCHAR(30),
    is_on_time           BOOLEAN,
    lead_time_days       FLOAT,
    loaded_at            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP
)
CLUSTER BY (date_key, supplier_key);


-- ── FACT TABLE: Incidents ─────────────────────────────────────────────────
-- Grain: one row per operational incident.
CREATE TABLE IF NOT EXISTS analytics.fact_incidents (
    incident_id          VARCHAR(100) NOT NULL,
    opened_date_key      INT          REFERENCES analytics.dim_date(date_key),
    cost_center_key      INT          REFERENCES analytics.dim_cost_center(cost_center_key),
    priority             VARCHAR(5),
    resolution_hours     FLOAT,
    sla_met              BOOLEAN,
    loaded_at            TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP
)
CLUSTER BY (opened_date_key, priority);


-- ── KPI RESULTS TABLE ─────────────────────────────────────────────────────
-- Aggregated output of the KPI aggregation layer. Used by Power BI dashboards.
CREATE TABLE IF NOT EXISTS analytics.kpi_results (
    kpi_id          INT AUTOINCREMENT PRIMARY KEY,
    domain          VARCHAR(50),
    kpi_name        VARCHAR(100),
    period          VARCHAR(20),
    value           FLOAT,
    unit            VARCHAR(20),
    grain           VARCHAR(200),
    computed_at     TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP
);


-- ── PERFORMANCE VIEWS ─────────────────────────────────────────────────────
-- Pre-aggregated views consumed by Power BI to minimize DAX complexity.

CREATE OR REPLACE VIEW analytics.v_finance_monthly_summary AS
SELECT
    d.fiscal_year,
    d.month_name,
    cc.department,
    SUM(ft.amount)          AS actual_revenue,
    COUNT(ft.transaction_id) AS transaction_count,
    SUM(CASE WHEN ft.is_anomaly THEN 1 ELSE 0 END) AS anomaly_count
FROM analytics.fact_transactions ft
JOIN analytics.dim_date       d  ON ft.date_key        = d.date_key
JOIN analytics.dim_cost_center cc ON ft.cost_center_key = cc.cost_center_key
GROUP BY 1, 2, 3;


CREATE OR REPLACE VIEW analytics.v_supply_chain_monthly_summary AS
SELECT
    d.fiscal_year,
    d.month_name,
    s.region,
    s.tier,
    COUNT(e.event_id)                               AS total_deliveries,
    SUM(CASE WHEN e.is_on_time THEN 1 ELSE 0 END)  AS on_time_deliveries,
    AVG(e.lead_time_days)                           AS avg_lead_time
FROM analytics.fact_supply_chain_events e
JOIN analytics.dim_date     d ON e.date_key     = d.date_key
JOIN analytics.dim_supplier s ON e.supplier_key = s.supplier_key
GROUP BY 1, 2, 3, 4;
