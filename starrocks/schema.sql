-- Bronze layer (ADR 0010): each document as it arrived from Elasticsearch, written
-- by SeaTunnel with no transform. Nested objects and the Status history array are
-- kept as their raw JSON text. Primary Key tables: a re-copied document replaces
-- its earlier row (ADR 0005). The Silver layer, in the `platform` database, is
-- built from these tables by dbt (see the dbt folder), and the Gold layer, in
-- `gold`, from Silver.
CREATE DATABASE IF NOT EXISTS bronze;
CREATE DATABASE IF NOT EXISTS platform;
CREATE DATABASE IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS bronze.orders (
    order_id        VARCHAR(36)    NOT NULL,
    investor        VARCHAR(1024)  NOT NULL,
    fund            VARCHAR(1024)  NOT NULL,
    side            VARCHAR(4)     NOT NULL,
    units           DECIMAL(18,4)  NOT NULL,
    amount          DECIMAL(18,2)  NOT NULL,
    status          VARCHAR(12)    NOT NULL,
    status_history  VARCHAR(65533) NOT NULL,
    created_at      DATETIME       NOT NULL,
    updated_at      DATETIME       NOT NULL
)
PRIMARY KEY (order_id)
DISTRIBUTED BY HASH (order_id) BUCKETS 8
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS bronze.deposits (
    deposit_id   VARCHAR(36)   NOT NULL,
    investor     VARCHAR(1024) NOT NULL,
    amount       DECIMAL(18,2) NOT NULL,
    created_at   DATETIME      NOT NULL,
    updated_at   DATETIME      NOT NULL
)
PRIMARY KEY (deposit_id)
DISTRIBUTED BY HASH (deposit_id) BUCKETS 4
PROPERTIES ("replication_num" = "1");

CREATE TABLE IF NOT EXISTS bronze.fund_prices (
    price_id     VARCHAR(24)   NOT NULL,
    fund         VARCHAR(1024) NOT NULL,
    price_date   DATE          NOT NULL,
    price        DECIMAL(18,4) NOT NULL,
    updated_at   DATETIME      NOT NULL
)
PRIMARY KEY (price_id)
DISTRIBUTED BY HASH (price_id) BUCKETS 2
PROPERTIES ("replication_num" = "1");

-- One row per Batch. The next Batch starts from the latest succeeded Cutoff
-- minus the Overlap window (ADRs 0003, 0007); failed Batches never move it.
CREATE DATABASE IF NOT EXISTS pipeline;

CREATE TABLE IF NOT EXISTS pipeline.batches (
    batch_number       BIGINT        NOT NULL,
    window_start       DATETIME      NOT NULL,
    cutoff             DATETIME      NOT NULL,
    started_at         DATETIME      NOT NULL,
    finished_at        DATETIME      NULL,
    outcome            VARCHAR(12)   NOT NULL,
    documents_read     BIGINT        NULL,
    documents_written  BIGINT        NULL,
    seatunnel_job_id   VARCHAR(32)   NULL,
    note               VARCHAR(1024) NULL,
    -- seconds per step (bronze, silver, tests, gold) and each dbt test's result, as JSON
    steps_s            VARCHAR(256)  NULL,
    dbt_tests          VARCHAR(8192) NULL
)
PRIMARY KEY (batch_number)
DISTRIBUTED BY HASH (batch_number) BUCKETS 1
PROPERTIES ("replication_num" = "1");
