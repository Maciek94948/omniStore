package com.omnistore.payment;

import com.omnistore.contracts.AuthorizePayment;
import java.math.BigDecimal;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class PaymentHandler {
    private static final BigDecimal LIMIT = new BigDecimal("10000");

    private final JdbcClient jdbc;

    public PaymentHandler(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @RetryableTopic(attempts = "4", backoff = @Backoff(delay = 1000, multiplier = 2),
            retryTopicSuffix = "-payment-retry", dltTopicSuffix = "-payment-dlt",
            numPartitions = "6", replicationFactor = "1")
    @KafkaListener(topics = "payment-commands")
    @Transactional
    public void on(ConsumerRecord<String, Object> record) {
        if (!(record.value() instanceof AuthorizePayment command)) return;
        UUID orderId = UUID.fromString(command.getOrderId());
        BigDecimal amount = new BigDecimal(command.getAmount());
        boolean rejected = amount.compareTo(LIMIT) > 0;
        // klucz glowny order_id: jedno zamowienie = najwyzej jedna platnosc
        int inserted = jdbc.sql("INSERT INTO payments (order_id, amount, status) VALUES (?, ?, ?) ON CONFLICT DO NOTHING")
                .params(orderId, amount, rejected ? "FAILED" : "AUTHORIZED").update();
        if (inserted == 0) return;
        UUID eventId = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO outbox_events (id, topic, message_key, type, payload)
                VALUES (?, 'payment-events', ?, ?, jsonb_build_object(
                    'eventId', ?::text, 'orderId', ?::text, 'reason', ?::text))""")
                .params(eventId, orderId.toString(), rejected ? "PaymentFailed" : "PaymentAuthorized",
                        eventId.toString(), orderId.toString(), rejected ? "Przekroczony limit" : "")
                .update();
    }
}
