package com.payments.producer.controller;

import com.payments.producer.model.PaymentInitiatedEvent;
import com.payments.producer.service.PaymentProducerService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;

/**
 * HTTP entry point for triggering payment-initiated events.
 * Accepts POST /payments/initiate with a JSON body.
 */
@RestController
@RequestMapping("/payments")
public class PaymentController {

    private final PaymentProducerService producerService;

    public PaymentController(PaymentProducerService producerService) {
        this.producerService = producerService;
    }

    /**
     * POST /payments/initiate
     *
     * Body: { "fromAccount": "ACC-001", "toAccount": "ACC-002",
     *         "amount": "500.00", "currency": "ZAR", "reference": "INV-2024-001" }
     */
    @PostMapping("/initiate")
    public ResponseEntity<Map<String, String>> initiate(@RequestBody PaymentRequest req) {
        PaymentInitiatedEvent event = PaymentInitiatedEvent.create(
                req.fromAccount(),
                req.toAccount(),
                new BigDecimal(req.amount()),
                req.currency(),
                req.reference()
        );

        producerService.send(event);

        return ResponseEntity.accepted().body(Map.of(
                "eventId", event.eventId(),
                "status",  "accepted",
                "message", "Payment event queued for publishing"
        ));
    }

    public record PaymentRequest(
            String fromAccount,
            String toAccount,
            String amount,
            String currency,
            String reference
    ) {}
}
