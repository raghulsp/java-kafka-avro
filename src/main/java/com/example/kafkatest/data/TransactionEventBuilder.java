package com.example.kafkatest.data;

import com.example.kafkatest.avro.TransactionEvent;
import com.example.kafkatest.avro.TransactionType;

import java.time.Instant;
import java.util.UUID;

public class TransactionEventBuilder { // class

    private String          transactionId = UUID.randomUUID().toString();
    private String          accountId     = "account-default";
    private double          amount        = 100.0;
    private String          currency      = "USD";
    private long            timestamp     = Instant.now().toEpochMilli();
    private TransactionType type          = TransactionType.DEBIT;

    private TransactionEventBuilder() {}

    public static TransactionEventBuilder aTransaction() {
        return new TransactionEventBuilder();
    }

    public TransactionEventBuilder withTransactionId(String transactionId) {
        this.transactionId = transactionId;
        return this;
    }

    public TransactionEventBuilder withAccountId(String accountId) {
        this.accountId = accountId;
        return this;
    }

    public TransactionEventBuilder withAmount(double amount) {
        this.amount = amount;
        return this;
    }

    public TransactionEventBuilder withCurrency(String currency) {
        this.currency = currency;
        return this;
    }

    public TransactionEventBuilder withTimestamp(long epochMs) {
        this.timestamp = epochMs;
        return this;
    }

    public TransactionEventBuilder withType(TransactionType type) {
        this.type = type;
        return this;
    }

    /** Sets amount to threshold + 1 so the Spark job WILL emit a notification. */
    public TransactionEventBuilder aboveThreshold(double threshold) {
        this.amount = threshold + 1.0;
        return this;
    }

    /** Sets amount to threshold - 1 so the Spark job WILL NOT emit a notification. */
    public TransactionEventBuilder belowThreshold(double threshold) {
        this.amount = Math.max(0.0, threshold - 1.0);
        return this;
    }

    public TransactionEvent build() {
        return TransactionEvent.newBuilder()
                .setTransactionId(transactionId)
                .setAccountId(accountId)
                .setAmount(amount)
                .setCurrency(currency)
                .setTimestamp(Instant.ofEpochMilli(timestamp))
                .setType(type)
                .build();
    }
}
