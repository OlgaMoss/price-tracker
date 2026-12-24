-- Новые наблюдения имеют UUID, а legacy и v2 идентифицируются исходной записью Kafka.
CREATE TABLE processed_price_messages (
    event_id uuid,
    original_topic text,
    original_partition integer,
    original_offset bigint,
    fingerprint bytea NOT NULL,
    fingerprint_version integer NOT NULL,
    processed_at timestamp with time zone NOT NULL,

    CONSTRAINT ck_processed_price_messages_identity CHECK (
        (event_id IS NOT NULL AND original_topic IS NULL
            AND original_partition IS NULL AND original_offset IS NULL)
        OR
        (event_id IS NULL AND original_topic IS NOT NULL AND original_topic <> ''
            AND original_partition IS NOT NULL AND original_offset IS NOT NULL)
    ),
    CONSTRAINT ck_processed_price_messages_partition CHECK (original_partition >= 0),
    CONSTRAINT ck_processed_price_messages_offset CHECK (original_offset >= 0),
    CONSTRAINT ck_processed_price_messages_fingerprint CHECK (octet_length(fingerprint) = 32),
    CONSTRAINT uq_processed_price_messages_event UNIQUE (event_id),
    CONSTRAINT uq_processed_price_messages_record UNIQUE (original_topic, original_partition, original_offset)
);
