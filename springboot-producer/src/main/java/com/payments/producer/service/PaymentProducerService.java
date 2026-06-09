package com.payments.producer.service;

import com.payments.producer.model.PaymentInitiatedEvent;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.AuthorizationException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SerializationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.Set;
import java.util.concurrent.CompletableFuture;

/**
 * Sends PaymentInitiatedEvent messages to Kafka.
 *
 * Key design decisions:
 * - Async send with callback (never blocks the calling thread).
 * - fromAccount used as partition key — guarantees ordering of all events
 *   from the same account across the payment-initiated topic.
 * - Fatal errors are routed to the DLT immediately; retriable errors are
 *   handled automatically by the producer client and only surface here
 *   after delivery.timeout.ms is exhausted.
 */
@Service
public class PaymentProducerService {

    private static final Logger log = LoggerFactory.getLogger(PaymentProducerService.class);

    /** These exception types will never succeed on retry — route straight to DLT. */
    private static final Set<Class<? extends Exception>> FATAL_EXCEPTIONS = Set.of(
            RecordTooLargeException.class,
            AuthorizationException.class,
            SerializationException.class
    );

    private final KafkaTemplate<String, PaymentInitiatedEvent> kafkaTemplate;
    private final String topic;
    private final String dltTopic;

    public PaymentProducerService(
            KafkaTemplate<String, PaymentInitiatedEvent> kafkaTemplate,
            @Value("${topic.payment-initiated}") String topic
    ) {
        this.kafkaTemplate = kafkaTemplate;
        this.topic         = topic;
        this.dltTopic      = topic + ".dlt";
    }

    /**
     * Publishes a payment-initiated event asynchronously.
     *
     * The partition key is fromAccount so that all events originating from
     * the same account are written to the same partition in arrival order.
     *
     * @return CompletableFuture that completes when the broker acks (or fails).
     */
    public CompletableFuture<SendResult<String, PaymentInitiatedEvent>> send(
            PaymentInitiatedEvent event
    ) {
        // Build the ProducerRecord explicitly so we control the partition key.
        // Using fromAccount as the key means the same account always routes to
        // the same partition — preserving event ordering per account.
        ProducerRecord<String, PaymentInitiatedEvent> record =
                new ProducerRecord<>(topic, event.fromAccount(), event);

        log.info("[PRODUCER] Sending event eventId={} fromAccount={} toAccount={} amount={} {}",
                event.eventId(), event.fromAccount(), event.toAccount(),
                event.amount(), event.currency());

        CompletableFuture<SendResult<String, PaymentInitiatedEvent>> future =
                kafkaTemplate.send(record);

        // ── Async callback ───────────────────────────────────────────────────
        // This fires on the Kafka sender I/O thread — never call send() here.
        future.whenComplete((result, ex) -> {
            if (ex == null) {
                onSuccess(event, result.getRecordMetadata());
            } else {
                onFailure(event, ex);
            }
        });

        return future;
    }

    // ── Private helpers ──────────────────────────────────────────────────────

    private void onSuccess(PaymentInitiatedEvent event, RecordMetadata meta) {
        log.info("[PRODUCER] ACK received eventId={} topic={} partition={} offset={} timestamp={}",
                event.eventId(), meta.topic(), meta.partition(), meta.offset(), meta.timestamp());
    }

    private void onFailure(PaymentInitiatedEvent event, Throwable ex) {
        if (isFatal(ex)) {
            // Fatal — will never succeed. Route to DLT immediately.
            log.error("[PRODUCER] FATAL error eventId={} error={} message={} — routing to DLT",
                    event.eventId(), ex.getClass().getSimpleName(), ex.getMessage());
            sendToDlt(event, ex);
        } else {
            // Retriable — producer already exhausted delivery.timeout.ms.
            // Route to DLT so the record is not lost and can be replayed.
            log.error("[PRODUCER] RETRIABLE error exhausted eventId={} error={} message={} — routing to DLT",
                    event.eventId(), ex.getClass().getSimpleName(), ex.getMessage());
            sendToDlt(event, ex);
        }
    }

    private boolean isFatal(Throwable ex) {
        return FATAL_EXCEPTIONS.stream().anyMatch(c -> c.isInstance(ex) || c.isInstance(ex.getCause()));
    }

    /**
     * Sends a failed record to the dead-letter topic.
     *
     * The DLT record preserves the original payload and attaches diagnostic
     * headers so a replay consumer can filter by error type and re-publish
     * once the root cause is fixed.
     *
     * If the DLT write itself fails, the record is logged as DLT_FALLBACK —
     * your log aggregator alert should fire on this marker.
     */
    private void sendToDlt(PaymentInitiatedEvent event, Throwable originalError) {
        ProducerRecord<String, PaymentInitiatedEvent> dltRecord =
                new ProducerRecord<>(dltTopic, event.fromAccount(), event);

        // Attach diagnostic headers for replay filtering
        dltRecord.headers()
                .add("x-error-type",      className(originalError))
                .add("x-error-message",   message(originalError))
                .add("x-source-topic",    topic.getBytes())
                .add("x-service-id",      "springboot-producer".getBytes());

        kafkaTemplate.send(dltRecord).whenComplete((r, ex) -> {
            if (ex != null) {
                // DLT write also failed — last-resort structured log.
                log.error("DLT_FALLBACK eventId={} payload={} originalError={} dltError={}",
                        event.eventId(), event, originalError.getMessage(), ex.getMessage());
            } else {
                log.warn("[DLT] Record written eventId={} dltTopic={}", event.eventId(), dltTopic);
            }
        });
    }

    private byte[] className(Throwable t) {
        return t.getClass().getSimpleName().getBytes();
    }

    private byte[] message(Throwable t) {
        return (t.getMessage() != null ? t.getMessage() : "unknown").getBytes();
    }
}
