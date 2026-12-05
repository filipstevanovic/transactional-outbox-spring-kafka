package com.fstevanovic.outbox.shipping.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConsumerConfig {

    /**
     * A message that keeps failing (a poison pill) is retried briefly and then skipped with an error
     * log, so one bad record cannot block the partition. A real system would send it to a dead-letter
     * topic instead.
     */
    @Bean
    public DefaultErrorHandler errorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(200L, 2L));
    }
}
