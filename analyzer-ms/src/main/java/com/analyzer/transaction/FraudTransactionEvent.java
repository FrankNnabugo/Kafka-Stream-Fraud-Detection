package com.analyzer.transaction;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@AllArgsConstructor
@NoArgsConstructor
public class FraudTransactionEvent {
    private String eventId;
    private String transactionId;
    private int amount;
}
