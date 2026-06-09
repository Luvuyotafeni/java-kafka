package com.payments.producer.config;

import com.payments.producer.model.PaymentInitiatedEvent;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Explicit producer configuration.
 *
 * Every setting is annotated so the intent is clear at a glance.
 * application.yml drives the values; this class documents the why.
 */
@Configuration
public class KafkaProducerConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Bean
    public ProducerFactory<String, PaymentInitiatedEvent> producerFactory() {
        Map<String, Object> props = new HashMap<>();

        // ── Connectivity ─────────────────────────────────────────────────────
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

        // ── Serialisation ─────────────────────────────────────────────────────
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,   StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);

        // ── Reliability ───────────────────────────────────────────────────────
        // acks=all: leader waits for all ISRs before acknowledging.
        // The strongest durability guarantee available at the producer.
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        // Idempotence: enables PID + sequence-number dedup at the broker.
        // Guarantees exactly-once delivery within one producer session.
        // Also forces acks=all and retries=MAX_INT (both already set here
        // explicitly for clarity).
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);

        // Retries: MAX_VALUE defers control entirely to delivery.timeout.ms.
        // The client will keep retrying until the timeout window expires.
        props.put(ProducerConfig.RETRIES_CONFIG, Integer.MAX_VALUE);

        // Total delivery timeout including all retry attempts and backoff.
        // 120 s is the production default; reduce in lower environments if
        // faster failure detection is more important than durability.
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);

        // Backoff between retries — prevents hammering a recovering broker.
        props.put(ProducerConfig.RETRY_BACKOFF_MS_CONFIG, 100);

        // Must be ≤ 5 when idempotence is enabled so the broker can detect
        // out-of-order sequence numbers from concurrent in-flight batches.
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);

        // ── Performance ───────────────────────────────────────────────────────
        // Wait up to 5 ms to fill a batch before flushing to the broker.
        // Even a small linger significantly improves batch fill rate and
        // compression ratio under moderate-to-high throughput.
        props.put(ProducerConfig.LINGER_MS_CONFIG, 5);

        // Maximum batch size in bytes. Flush happens at linger.ms OR batch.size,
        // whichever is reached first.
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 32_768);

        // lz4: best default compression. Near-zero decompression overhead,
        // good ratio on JSON. Applied per batch before the network write.
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");

        // Total record accumulator memory. When full, send() blocks for
        // max.block.ms then throws BufferExhaustedException.
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33_554_432L);

        // How long send() will block for buffer space before throwing.
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 5_000);

        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<String, PaymentInitiatedEvent> kafkaTemplate(
            ProducerFactory<String, PaymentInitiatedEvent> producerFactory
    ) {
        return new KafkaTemplate<>(producerFactory);
    }
}
