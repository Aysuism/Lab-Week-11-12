package com.example.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/events")
public class EventProducerController {

    private static final String[] TYPES = {"CREATED", "PAID", "SHIPPED"};

    private final KafkaTemplate<String, String> keyed;
    private final KafkaTemplate<String, String> roundRobin;
    private final ObjectMapper mapper;
    private final String topic;

    public EventProducerController(@Qualifier("keyedTemplate") KafkaTemplate<String, String> keyed,
                                   @Qualifier("roundRobinTemplate") KafkaTemplate<String, String> roundRobin,
                                   ObjectMapper mapper,
                                   @Value("${app.topic}") String topic) {
        this.keyed = keyed;
        this.roundRobin = roundRobin;
        this.mapper = mapper;
        this.topic = topic;
    }

    // 10 customers x 3 events. mode = keyed (key = customerId) or rr (no key, round robin)
    @PostMapping("/send")
    public Map<String, Object> send(@RequestParam(defaultValue = "keyed") String mode) throws Exception {
        int count = 0;
        for (int c = 1; c <= 10; c++) {
            String customer = "c" + c;
            for (int seq = 1; seq <= 3; seq++) {
                OrderEvent event = new OrderEvent(UUID.randomUUID().toString(), mode, customer, TYPES[seq - 1], seq);
                String json = mapper.writeValueAsString(event);
                if (mode.equals("keyed")) {
                    keyed.send(topic, customer, json);
                } else {
                    roundRobin.send(topic, (String) null, json);
                }
                count++;
            }
        }
        return Map.of("mode", mode, "sent", count);
    }

    // one single event (for the crash test in Task 3)
    @PostMapping("/one")
    public Map<String, Object> one() throws Exception {
        OrderEvent event = new OrderEvent(UUID.randomUUID().toString(), "one", "c1", "CREATED", 1);
        keyed.send(topic, "c1", mapper.writeValueAsString(event));
        return Map.of("sent", 1, "eventId", event.eventId());
    }
}