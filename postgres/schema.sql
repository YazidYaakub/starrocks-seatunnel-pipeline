-- Legacy pipeline target (ADRs 0009, 0010): the Python job flattens nested
-- objects into columns and splits Status history into a child table before
-- loading. Primary keys make a re-copied document replace its earlier row;
-- the index on created_at is the kind a reporting database would carry for
-- date filters.
CREATE TABLE IF NOT EXISTS orders (
    order_id               VARCHAR(36)   PRIMARY KEY,
    investor_id            VARCHAR(16)   NOT NULL,
    investor_country       VARCHAR(2)    NOT NULL,
    investor_risk_profile  VARCHAR(16)   NOT NULL,
    fund_id                VARCHAR(8)    NOT NULL,
    fund_name              VARCHAR(64)   NOT NULL,
    fund_currency          VARCHAR(3)    NOT NULL,
    side                   VARCHAR(4)    NOT NULL,
    units                  NUMERIC(18,4) NOT NULL,
    amount                 NUMERIC(18,2) NOT NULL,
    status                 VARCHAR(12)   NOT NULL,
    created_at             TIMESTAMP(6)  NOT NULL,
    updated_at             TIMESTAMP(6)  NOT NULL
);
CREATE INDEX IF NOT EXISTS orders_fund_created ON orders (fund_id, created_at);

-- Each Order's Status history array, split into one row per entry (seq is the
-- entry's position, from 1). A copied Order replaces all of its rows.
CREATE TABLE IF NOT EXISTS order_status_history (
    order_id  VARCHAR(36)  NOT NULL,
    seq       INTEGER      NOT NULL,
    status    VARCHAR(12)  NOT NULL,
    at        TIMESTAMP(6) NOT NULL,
    PRIMARY KEY (order_id, seq)
);

CREATE TABLE IF NOT EXISTS deposits (
    deposit_id             VARCHAR(36)   PRIMARY KEY,
    investor_id            VARCHAR(16)   NOT NULL,
    investor_country       VARCHAR(2)    NOT NULL,
    investor_risk_profile  VARCHAR(16)   NOT NULL,
    amount                 NUMERIC(18,2) NOT NULL,
    created_at             TIMESTAMP(6)  NOT NULL,
    updated_at             TIMESTAMP(6)  NOT NULL
);

CREATE TABLE IF NOT EXISTS fund_prices (
    price_id       VARCHAR(24)   PRIMARY KEY,
    fund_id        VARCHAR(8)    NOT NULL,
    fund_name      VARCHAR(64)   NOT NULL,
    fund_currency  VARCHAR(3)    NOT NULL,
    price_date     DATE          NOT NULL,
    price          NUMERIC(18,4) NOT NULL,
    updated_at     TIMESTAMP(6)  NOT NULL
);

-- One Last-copied time per index; it moves only when a run commits.
CREATE TABLE IF NOT EXISTS last_copied (
    index_name   VARCHAR(32)   PRIMARY KEY,
    last_copied  TIMESTAMP(6)  NOT NULL
);

CREATE TABLE IF NOT EXISTS runs (
    run_id              BIGSERIAL     PRIMARY KEY,
    index_name          VARCHAR(32)   NOT NULL,
    started_at          TIMESTAMP(6)  NOT NULL,
    finished_at         TIMESTAMP(6),
    last_copied_before  TIMESTAMP(6),
    last_copied_after   TIMESTAMP(6),
    documents_copied    BIGINT,
    outcome             VARCHAR(12)   NOT NULL,
    note                TEXT
);
