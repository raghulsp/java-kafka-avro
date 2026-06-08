package com.example.kafkatest.data;

import com.example.kafkatest.avro.NotificationChannel;
import com.example.kafkatest.avro.NotificationEvent;

import java.time.Instant;
import java.util.UUID;

public class NotificationEventBuilder { // class

    private String              notificationId     = UUID.randomUUID().toString();
    private String              accountId          = "account-default";
    private NotificationChannel channel            = NotificationChannel.EMAIL;
    private String              message            = "Default notification message";
    private long                timestamp          = Instant.now().toEpochMilli();
    private String              sourceTransactionId = UUID.randomUUID().toString();

    private NotificationEventBuilder() {}

    public static NotificationEventBuilder aNotification() {
        return new NotificationEventBuilder();
    }

    public NotificationEventBuilder withNotificationId(String notificationId) {
        this.notificationId = notificationId;
        return this;
    }

    public NotificationEventBuilder withAccountId(String accountId) {
        this.accountId = accountId;
        return this;
    }

    public NotificationEventBuilder withChannel(NotificationChannel channel) {
        this.channel = channel;
        return this;
    }

    public NotificationEventBuilder withMessage(String message) {
        this.message = message;
        return this;
    }

    public NotificationEventBuilder withTimestamp(long epochMs) {
        this.timestamp = epochMs;
        return this;
    }

    public NotificationEventBuilder withSourceTransactionId(String sourceTransactionId) {
        this.sourceTransactionId = sourceTransactionId;
        return this;
    }

    public NotificationEvent build() {
        return NotificationEvent.newBuilder()
                .setNotificationId(notificationId)
                .setAccountId(accountId)
                .setChannel(channel)
                .setMessage(message)
                .setTimestamp(Instant.ofEpochMilli(timestamp))
                .setSourceTransactionId(sourceTransactionId)
                .build();
    }
}
