package com.example.order;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RoundRobinPartitioner;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConfig {

    @Bean
    public KafkaTemplate<String, String> keyedTemplate(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrap) {
        return build(bootstrap, false);
    }

    @Bean
    public KafkaTemplate<String, String> roundRobinTemplate(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrap) {
        return build(bootstrap, true);
    }

    private KafkaTemplate<String, String> build(String bootstrap, boolean roundRobin) {
        Map<String, Object> config = new HashMap<>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        if (roundRobin) {
            config.put(ProducerConfig.PARTITIONER_CLASS_CONFIG, RoundRobinPartitioner.class);
        }
        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(config));
    }
}