CREATE TABLE IF NOT EXISTS saved_event (
                                           id BIGSERIAL PRIMARY KEY,
                                           event_id VARCHAR(64) NOT NULL,
    customer_id VARCHAR(20),
    event_type VARCHAR(20),
    seq INT,
    kafka_partition INT,
    kafka_offset BIGINT,
    saved_at TIMESTAMP NOT NULL DEFAULT now()
    );

CREATE TABLE IF NOT EXISTS processed_event (
                                               event_id VARCHAR(64) PRIMARY KEY
    );