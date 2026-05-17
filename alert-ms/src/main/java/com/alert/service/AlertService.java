package com.alert.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class AlertService {
    @KafkaListener(
            topics = "${spring.kafka.topics.output}",
            groupId = "alert-ms")
    public void consumeFraudStream(@Payload FraudTransactionEvent event, Acknowledgment ack){
        log.info("Alert!! -- Event received for fraudulent transactions {} - {} - {}",
                event.getEventId(),
                event.getTransactionId(),
                event.getAmount());
        ack.acknowledge();
    }
}
