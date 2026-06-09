package com.payments.producer.model;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

/**
 * Represents a payment-initiated domain event.
 *
 * fromAccount and toAccount are first-class fields on the event —
 * they also serve as candidate partition keys so all events for the
 * same source account land on the same partition (preserving order).
 */
public record PaymentInitiatedEvent(

        @JsonProperty("eventId")
        String eventId,

        @JsonProperty("fromAccount")
        String fromAccount,

        @JsonProperty("toAccount")
        String toAccount,

        @JsonProperty("amount")
        BigDecimal amount,

        @JsonProperty("currency")
        String currency,

        @JsonProperty("reference")
        String reference,

        @JsonProperty("initiatedAt")
        @JsonFormat(shape = JsonFormat.Shape.STRING)
        Instant initiatedAt,

        @JsonProperty("source")
        String source

) {
    /** Convenience factory — generates a new eventId and timestamp. */
    public static PaymentInitiatedEvent create(
            String fromAccount,
            String toAccount,
            BigDecimal amount,
            String currency,
            String reference
    ) {
        return new PaymentInitiatedEvent(
                UUID.randomUUID().toString(),
                fromAccount,
                toAccount,
                amount,
                currency,
                reference,
                Instant.now(),
                "springboot-producer"
        );
    }
}
