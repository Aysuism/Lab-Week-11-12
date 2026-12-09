package com.example.order;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

@Repository
public class EventStore {

    private final JdbcTemplate jdbc;

    public EventStore(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    // Both inserts are in ONE transaction. Returns false if the event was already processed.
    @Transactional
    public boolean save(OrderEvent e, int partition, long offset, boolean idempotent) {
        if (idempotent) {
            int inserted = jdbc.update(
                    "INSERT INTO processed_event(event_id) VALUES (?) ON CONFLICT DO NOTHING", e.eventId());
            if (inserted == 0) {
                return false;
            }
        }
        jdbc.update("INSERT INTO saved_event(event_id, customer_id, event_type, seq, kafka_partition, kafka_offset) "
                        + "VALUES (?, ?, ?, ?, ?, ?)",
                e.eventId(), e.customerId(), e.type(), e.seq(), partition, offset);
        return true;
    }
}