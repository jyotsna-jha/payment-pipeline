-- ─── DROP TABLES (clean slate on each run) ──────────────────────
DROP TABLE IF EXISTS fact_fraud_signals CASCADE;
DROP TABLE IF EXISTS fact_settlement_daily CASCADE;
DROP TABLE IF EXISTS fact_transactions CASCADE;
DROP TABLE IF EXISTS dim_merchant CASCADE;
DROP TABLE IF EXISTS dim_card CASCADE;
DROP TABLE IF EXISTS dim_date CASCADE;

-- ─── DIMENSION: DATE ─────────────────────────────────────────────
-- One row per unique date. Breaks date into parts for easy filtering.
CREATE TABLE dim_date (
    date_id      SERIAL PRIMARY KEY,
    full_date    DATE NOT NULL UNIQUE,
    day          INT NOT NULL,
    month        INT NOT NULL,
    year         INT NOT NULL,
    quarter      INT NOT NULL,
    day_of_week  INT NOT NULL,   -- 1=Monday, 7=Sunday
    is_weekend   BOOLEAN NOT NULL
);

-- ─── DIMENSION: CARD ─────────────────────────────────────────────
-- One row per unique card hash. Never stores actual card numbers.
CREATE TABLE dim_card (
    card_id      SERIAL PRIMARY KEY,
    card_hash    VARCHAR(64) NOT NULL UNIQUE,
    first_seen   TIMESTAMP,
    last_seen    TIMESTAMP
);

-- ─── DIMENSION: MERCHANT ─────────────────────────────────────────
-- One row per unique merchant.
CREATE TABLE dim_merchant (
    merchant_id      VARCHAR(20) PRIMARY KEY,
    first_seen       TIMESTAMP,
    last_seen        TIMESTAMP,
    total_transactions INT DEFAULT 0
);

-- ─── FACT: TRANSACTIONS ──────────────────────────────────────────
-- One row per payment transaction. Foreign keys to all dims.
CREATE TABLE fact_transactions (
    transaction_id   VARCHAR(50) PRIMARY KEY,
    date_id          INT REFERENCES dim_date(date_id),
    card_id          INT REFERENCES dim_card(card_id),
    merchant_id      VARCHAR(20) REFERENCES dim_merchant(merchant_id),
    amount           DECIMAL(18,2) NOT NULL,
    currency         VARCHAR(3) NOT NULL,
    mcc              VARCHAR(10),
    channel          VARCHAR(20),
    auth_result      VARCHAR(20),
    is_declined      BOOLEAN,
    location         VARCHAR(100),
    country_code     VARCHAR(5),
    ts_event         TIMESTAMP,
    silver_processed_at TIMESTAMP,
    gold_loaded_at   TIMESTAMP DEFAULT NOW()
);

-- ─── FACT: DAILY SETTLEMENT ──────────────────────────────────────
-- Aggregated: total amount per merchant per currency per day.
-- Used for the daily settlement CSV report.
CREATE TABLE fact_settlement_daily (
    id               SERIAL PRIMARY KEY,
    date_id          INT REFERENCES dim_date(date_id),
    merchant_id      VARCHAR(20) REFERENCES dim_merchant(merchant_id),
    currency         VARCHAR(3) NOT NULL,
    total_amount     DECIMAL(18,2),
    transaction_count INT,
    approved_count   INT,
    declined_count   INT,
    gold_loaded_at   TIMESTAMP DEFAULT NOW()
);

-- ─── FACT: FRAUD SIGNALS ─────────────────────────────────────────
-- All transactions flagged by fraud rules (from deadletter topic).
CREATE TABLE fact_fraud_signals (
    id               SERIAL PRIMARY KEY,
    transaction_id   VARCHAR(50),
    card_hash        VARCHAR(64),
    merchant_id      VARCHAR(20),
    amount           DECIMAL(18,2),
    currency         VARCHAR(3),
    rejection_reason VARCHAR(50),
    flagged_at       TIMESTAMP,
    gold_loaded_at   TIMESTAMP DEFAULT NOW()
);