package com.example.payment;

import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

@RestController
public class PayController {

    private final JdbcTemplate jdbc;

    public PayController(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @PostMapping("/pay")
    public ResponseEntity<Map<String, Object>> pay(
            @RequestParam(defaultValue = "0") int delayMs,
            @RequestParam(defaultValue = "0") int failRate,
            @RequestParam(defaultValue = "100") int amount,
            @RequestHeader(value = "Idempotency-Key", required = false) String key) throws InterruptedException {

        // 400: a wrong request. The caller must NOT retry this.
        if (amount <= 0) {
            return ResponseEntity.badRequest().body(Map.of("error", "amount must be bigger than 0"));
        }

        // random 503 (failRate is a percentage 0-100)
        if (ThreadLocalRandom.current().nextInt(100) < failRate) {
            return ResponseEntity.status(503).body(Map.of("error", "payment-service failed (random)"));
        }

        Long id;
        if (key == null) {
            id = jdbc.queryForObject("INSERT INTO payment(status) VALUES ('PROCESSING') RETURNING id", Long.class);
        } else {
            // save the key FIRST (before the sleep), so a retry sees it
            id = jdbc.query(
                    "INSERT INTO payment(idempotency_key, status) VALUES (?, 'PROCESSING') "
                            + "ON CONFLICT (idempotency_key) DO NOTHING RETURNING id",
                    rs -> rs.next() ? rs.getLong(1) : null, key);

            if (id == null) {
                // this key was used before: return the stored result, do not pay again
                Map<String, Object> row = jdbc.queryForMap(
                        "SELECT id, status FROM payment WHERE idempotency_key = ?", key);
                if ("PAID".equals(row.get("status"))) {
                    return ResponseEntity.ok(Map.of("paymentId", row.get("id"), "status", "PAID", "repeat", true));
                }
                return ResponseEntity.status(409).body(Map.of("error", "the first payment is still processing"));
            }
        }

        Thread.sleep(delayMs);
        jdbc.update("UPDATE payment SET status = 'PAID' WHERE id = ?", id);
        return ResponseEntity.ok(Map.of("paymentId", id, "status", "PAID", "repeat", false));
    }
}