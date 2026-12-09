package com.example.order;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

import java.util.Map;

@Service
public class PaymentClient {

    private static final Logger log = LoggerFactory.getLogger(PaymentClient.class);

    private final RestClient rest;

    public PaymentClient(RestClient paymentRestClient) {
        this.rest = paymentRestClient;
    }

    @CircuitBreaker(name = "payment", fallbackMethod = "paymentFallback")
    @Retry(name = "payment")
    public Map<String, Object> pay(String orderId, int amount, int delayMs, int failRate) {
        log.info("ATTEMPT: calling payment-service, orderId={} delayMs={} failRate={}", orderId, delayMs, failRate);
        return rest.post()
                .uri(b -> b.path("/pay")
                        .queryParam("amount", amount)
                        .queryParam("delayMs", delayMs)
                        .queryParam("failRate", failRate)
                        .build())
                .header("Idempotency-Key", orderId)
                .retrieve()
                .body(new ParameterizedTypeReference<Map<String, Object>>() {});
    }

    // fallback for every error and for an OPEN circuit
    private Map<String, Object> paymentFallback(String orderId, int amount, int delayMs, int failRate, Throwable t) {
        return Map.of("status", "payment pending",
                "reason", t.getClass().getSimpleName() + ": " + t.getMessage());
    }

    // fallback for a 400 (the caller made a mistake, not a service problem)
    private Map<String, Object> paymentFallback(String orderId, int amount, int delayMs, int failRate,
                                                HttpClientErrorException.BadRequest e) {
        return Map.of("status", "rejected", "reason", "payment-service answered 400");
    }
}