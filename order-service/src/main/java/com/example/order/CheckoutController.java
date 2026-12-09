package com.example.order;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.UUID;

@RestController
public class CheckoutController {

    private final PaymentClient payments;

    public CheckoutController(PaymentClient payments) {
        this.payments = payments;
    }

    @PostMapping("/checkout")
    public Map<String, Object> checkout(@RequestParam(defaultValue = "100") int amount,
                                        @RequestParam(defaultValue = "0") int delayMs,
                                        @RequestParam(defaultValue = "0") int failRate,
                                        @RequestParam(required = false) String orderId) {
        String id = (orderId != null) ? orderId : UUID.randomUUID().toString();
        long start = System.currentTimeMillis();

        Map<String, Object> result;
        try {
            result = payments.pay(id, amount, delayMs, failRate);
        } catch (Exception e) {
            // fallback answer
            result = Map.of("status", "payment pending",
                    "reason", e.getClass().getSimpleName() + ": " + e.getMessage());
        }

        return Map.of("orderId", id, "tookMs", System.currentTimeMillis() - start, "payment", result);
    }
}