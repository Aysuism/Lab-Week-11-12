package com.example.order;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.http.client.SimpleClientHttpRequestFactory;
import org.springframework.web.client.RestClient;

@Configuration
public class PaymentClientConfig {

    // timeout 0 = wait forever
    @Bean
    public RestClient paymentRestClient(@Value("${payment.url}") String url,
                                        @Value("${payment.connect-timeout-ms}") int connectMs,
                                        @Value("${payment.read-timeout-ms}") int readMs) {
        SimpleClientHttpRequestFactory factory = new SimpleClientHttpRequestFactory();
        factory.setConnectTimeout(connectMs);
        factory.setReadTimeout(readMs);
        return RestClient.builder().baseUrl(url).requestFactory(factory).build();
    }
}