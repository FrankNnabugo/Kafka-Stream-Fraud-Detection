package com.analyzer.transaction;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@RequiredArgsConstructor
@Slf4j
public class TransactionTopology {
    private final Serde<TransactionEvent> transactionSerde;
    private final Serde<FraudTransactionEvent> fraudSerde;

    @Value("${spring.kafka.topics.input}")
    private String input;

    @Value("${spring.kafka.topics.output}")
    private String output;

    @Bean
    public KStream<String, TransactionEvent> analyzeTransactions(StreamsBuilder builder){

        KStream<String, TransactionEvent> stream = builder
                .stream(input,
                        Consumed.with(Serdes.String(),
                                transactionSerde));

                stream
                        .filter((key, value)-> value != null && value.getAmount()>8000)
                        .peek((key, value)-> log.warn("FRAUD ALERT"))
                                .mapValues(value -> new FraudTransactionEvent(
                                        value.getEventId(),
                                        value.getTransactionId(),
                                        value.getAmount()
                                ))

                .to(output,
                Produced.with(
                        Serdes.String(),
                        fraudSerde));

        return stream;

    }

}
