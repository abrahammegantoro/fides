-- Fides outbox table.
--
-- Applications insert into this table in the same transaction as their own
-- business data. The Fides relay owns every column from "status" down.

CREATE SCHEMA IF NOT EXISTS outbox;

CREATE TABLE outbox.messages (
    -- Sent to Kafka as a header so consumers can ignore duplicates.
    id              uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    -- Insert order. Assigned at insert, not at commit, so it is only a reliable
    -- order for one aggregate when writers lock that aggregate's row first.
    seq             bigint      GENERATED ALWAYS AS IDENTITY,

    topic           text        NOT NULL CHECK (topic <> ''),
    -- Used as the Kafka message key, which keeps an aggregate on one partition.
    aggregate_id    text        NOT NULL CHECK (aggregate_id <> ''),
    event_type      text        NOT NULL CHECK (event_type <> ''),

    -- Already serialized by the application. The relay forwards it unchanged.
    payload         bytea       NOT NULL,
    content_type    text        NOT NULL
                    CHECK (content_type IN ('application/json', 'application/x-protobuf')),
    -- Full Protobuf message name, e.g. orders.v1.OrderCancelled.
    message_type    text,
    headers         jsonb       NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(headers) = 'object'),

    status          text        NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'published', 'failed', 'skipped')),
    attempts        int         NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    -- For a failed message, this is when it failed.
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    last_error      text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    published_at    timestamptz,

    CONSTRAINT messages_protobuf_needs_message_type
        CHECK (content_type <> 'application/x-protobuf' OR message_type IS NOT NULL),
    CONSTRAINT messages_published_at_matches_status
        CHECK ((status = 'published') = (published_at IS NOT NULL))
);

-- Finds the next messages to publish, oldest first.
CREATE INDEX messages_pending_idx ON outbox.messages (seq) WHERE status = 'pending';
-- Checks whether an earlier message is holding back its aggregate.
CREATE INDEX messages_unfinished_idx ON outbox.messages (topic, aggregate_id, seq)
    WHERE status IN ('pending', 'failed');
-- Finds published messages that are old enough to delete.
CREATE INDEX messages_published_idx ON outbox.messages (published_at) WHERE status = 'published';
-- Other messages for the same aggregate, in order.
CREATE INDEX messages_aggregate_idx ON outbox.messages (aggregate_id, seq);
-- The console's lists: newest first, and failed messages.
CREATE UNIQUE INDEX messages_seq_idx ON outbox.messages (seq);
CREATE INDEX messages_failed_idx ON outbox.messages (seq) WHERE status = 'failed';

-- What people did in the console. It copies the message's details because the
-- message itself may be deleted after it is published.
CREATE TABLE outbox.messages_actions (
    id           bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    message_id   uuid        NOT NULL,
    action       text        NOT NULL CHECK (action IN ('retry', 'skip')),
    reason       text,
    topic        text        NOT NULL,
    aggregate_id text        NOT NULL,
    event_type   text        NOT NULL,
    last_error   text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT messages_actions_skip_needs_reason CHECK (action <> 'skip' OR coalesce(reason, '') <> '')
);

CREATE INDEX messages_actions_message_idx ON outbox.messages_actions (message_id);
