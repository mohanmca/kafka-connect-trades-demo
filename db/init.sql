CREATE TABLE IF NOT EXISTS trades (
    trade_id VARCHAR(64) PRIMARY KEY,
    account_id VARCHAR(64) NOT NULL,
    "timestamp" VARCHAR(64) NOT NULL,
    payload_json CLOB NOT NULL
);
