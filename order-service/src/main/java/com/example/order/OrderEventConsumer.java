package com.example.order;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

@Component
public class OrderEventConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderEventConsumer.class);

    private final ObjectMapper mapper;
    private final EventStore store;
    private final Map<String, Integer> lastSeq = new ConcurrentHashMap<>();

    @Value("${app.crash-before-ack}")
    private boolean crashBeforeAck;
    @Value("${app.idempotent}")
    private boolean idempotent;
    @Value("${app.random-delay-ms}")
    private int randomDelayMs;

    public OrderEventConsumer(ObjectMapper mapper, EventStore store) {
        this.mapper = mapper;
        this.store = store;
    }

    @KafkaListener(topics = "${app.topic}", concurrency = "3")
    public void onMessage(ConsumerRecord<String, String> record, Acknowledgment ack) throws Exception {
        OrderEvent e;
        try {
            e = mapper.readValue(record.value(), OrderEvent.class);
        } catch (Exception ex) {
            // for example the plain messages from Task 1
            log.warn("skip a message that is not JSON: partition={} offset={}", record.partition(), record.offset());
            ack.acknowledge();
            return;
        }

        if (randomDelayMs > 0) {
            Thread.sleep(ThreadLocalRandom.current().nextInt(randomDelayMs));
        }

        // order check: did a smaller seq come AFTER a bigger one for the same customer?
        String k = e.batch() + "-" + e.customerId();
        if (lastSeq.merge(k, e.seq(), Math::max) > e.seq()) {
            log.warn("OUT OF ORDER! batch={} customer={} got seq={} after a bigger seq", e.batch(), e.customerId(), e.seq());
        }

        boolean saved = store.save(e, record.partition(), record.offset(), idempotent);
        log.info("partition={} offset={} key={} batch={} customer={} seq={} type={} -> {}",
                record.partition(), record.offset(), record.key(), e.batch(), e.customerId(),
                e.seq(), e.type(), saved ? "SAVED" : "DUPLICATE SKIPPED");

        if (crashBeforeAck) {
            log.error("CRASH now: after the save, before the ack");
            Runtime.getRuntime().halt(1);
        }

        ack.acknowledge();
    }
}