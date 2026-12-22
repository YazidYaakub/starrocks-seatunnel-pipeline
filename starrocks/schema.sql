CREATE DATABASE IF NOT EXISTS platform;

-- Primary Key table: the latest version of an Order replaces earlier rows (ADR 0005).
CREATE TABLE IF NOT EXISTS platform.orders (
    order_id     VARCHAR(36)   NOT NULL,
    investor_id  VARCHAR(16)   NOT NULL,
    fund_id      VARCHAR(8)    NOT NULL,
    side         VARCHAR(4)    NOT NULL,
    units        DECIMAL(18,4) NOT NULL,
    amount       DECIMAL(18,2) NOT NULL,
    status       VARCHAR(12)   NOT NULL,
    created_at   DATETIME      NOT NULL,
    updated_at   DATETIME      NOT NULL
)
PRIMARY KEY (order_id)
DISTRIBUTED BY HASH (order_id) BUCKETS 4
PROPERTIES ("replication_num" = "1");
