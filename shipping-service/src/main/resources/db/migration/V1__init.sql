CREATE TABLE shipment (
    id          UUID           PRIMARY KEY,
    order_id    VARCHAR(100)   NOT NULL UNIQUE,
    customer_id VARCHAR(100)   NOT NULL,
    amount      NUMERIC(12, 2) NOT NULL,
    status      VARCHAR(20)    NOT NULL,
    created_at  TIMESTAMPTZ    NOT NULL DEFAULT now()
);

-- One row per event ever handled. The primary key is what makes the consumer idempotent.
CREATE TABLE processed_event (
    event_id     UUID        PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
