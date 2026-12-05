CREATE TABLE orders (
    id          UUID           PRIMARY KEY,
    customer_id VARCHAR(100)   NOT NULL,
    amount      NUMERIC(12, 2) NOT NULL,
    status      VARCHAR(20)    NOT NULL,
    created_at  TIMESTAMPTZ    NOT NULL
);

-- Events to publish. Written in the same transaction as the business change, read by the relay.
CREATE TABLE outbox_event (
    id             UUID         PRIMARY KEY,
    -- Strictly increasing: the order in which events must be published.
    seq            BIGINT       GENERATED ALWAYS AS IDENTITY,
    aggregate_type VARCHAR(50)  NOT NULL,
    aggregate_id   VARCHAR(100) NOT NULL,
    event_type     VARCHAR(50)  NOT NULL,
    payload        TEXT         NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ,
    attempts       INT          NOT NULL DEFAULT 0,
    last_error     TEXT
);

-- The relay only ever looks at unpublished rows, so index only those.
CREATE INDEX outbox_event_pending_idx ON outbox_event (seq) WHERE published_at IS NULL;
CREATE INDEX outbox_event_aggregate_pending_idx ON outbox_event (aggregate_id, seq) WHERE published_at IS NULL;
