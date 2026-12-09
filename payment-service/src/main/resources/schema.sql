CREATE TABLE IF NOT EXISTS payment (
                                       id BIGSERIAL PRIMARY KEY,
                                       idempotency_key VARCHAR(100) UNIQUE,
    status VARCHAR(20) NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT now()
    );