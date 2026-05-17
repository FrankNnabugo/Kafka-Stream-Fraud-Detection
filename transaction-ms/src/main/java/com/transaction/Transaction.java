package com.transaction;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

@Service
@RequiredArgsConstructor
@Slf4j
public class Transaction {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${spring.kafka.topics.transaction}")
    private String topic;


    public void sendTransactions() {

        kafkaTemplate.executeInTransaction(operations -> {

            for (int i = 1; i < 10; i++) {
                String eventId = UUID.randomUUID().toString();
                String transactionId = UUID.randomUUID().toString();
                int amount = ThreadLocalRandom.current()
                        .nextInt(5000, 20001);

                TransactionEvent txn = new TransactionEvent(
                        eventId,
                        transactionId,
                        amount
                );

                operations.send(topic, txn.getEventId(), txn)
                        .whenComplete((metaData, throwable) -> {
                            if (throwable != null) {
                                log.error("Error publishing transaction event to kafka", throwable);
                                return;
                            }
                            log.info("Transaction event ({}) published to {} - {}",
                                    metaData.getProducerRecord().value(),
                                    metaData.getRecordMetadata().topic(),
                                    metaData.getRecordMetadata().partition());
                        });
            }
            return true;
        });
    }
}
