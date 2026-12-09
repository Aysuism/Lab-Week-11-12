package com.example.order;

public record OrderEvent(String eventId, String batch, String customerId, String type, int seq) {
}