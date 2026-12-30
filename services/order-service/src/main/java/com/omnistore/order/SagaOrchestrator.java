package com.omnistore.order;

import com.omnistore.contracts.PaymentAuthorized;
import com.omnistore.contracts.PaymentFailed;
import com.omnistore.contracts.StockRejected;
import com.omnistore.contracts.StockReserved;
import java.math.BigDecimal;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class SagaOrchestrator {
    private final JdbcClient jdbc;
    private final OrderService orders;

    public SagaOrchestrator(JdbcClient jdbc, OrderService orders) {
        this.jdbc = jdbc;
        this.orders = orders;
    }

    @RetryableTopic(attempts = "4", backoff = @Backoff(delay = 1000, multiplier = 2),
            retryTopicSuffix = "-order-retry", dltTopicSuffix = "-order-dlt",
            numPartitions = "6", replicationFactor = "1")
    @KafkaListener(topics = "inventory-events")
    @Transactional
    public void on(ConsumerRecord<String, Object> record) {
        if (record.value() instanceof StockReserved e) {
            UUID id = UUID.fromString(e.getOrderId());
            if (firstTime(e.getEventId()) && move(id, "PENDING", "PAYMENT_PENDING")) {
                BigDecimal total = jdbc.sql("SELECT total FROM orders WHERE id = ?")
                        .param(id).query(BigDecimal.class).single();
                orders.emit(id, "payment-commands", "AuthorizePayment", Map.of("amount", total.toPlainString()));
            }
        } else if (record.value() instanceof StockRejected e) {
            UUID id = UUID.fromString(e.getOrderId());
            if (firstTime(e.getEventId()) && move(id, "PENDING", "CANCELLED")) {
                orders.emit(id, "order-events", "OrderCancelled", Map.of("reason", e.getReason()));
            }
        }
    }

    @RetryableTopic(attempts = "4", backoff = @Backoff(delay = 1000, multiplier = 2),
            retryTopicSuffix = "-order-retry", dltTopicSuffix = "-order-dlt",
            numPartitions = "6", replicationFactor = "1")
    @KafkaListener(topics = "payment-events")
    @Transactional
    public void onPayment(ConsumerRecord<String, Object> record) {
        if (record.value() instanceof PaymentAuthorized e) {
            UUID id = UUID.fromString(e.getOrderId());
            if (firstTime(e.getEventId()) && move(id, "PAYMENT_PENDING", "CONFIRMED")) {
                orders.emit(id, "order-events", "OrderConfirmed", Map.of());
            }
        } else if (record.value() instanceof PaymentFailed e) {
            UUID id = UUID.fromString(e.getOrderId());
            if (firstTime(e.getEventId()) && move(id, "PAYMENT_PENDING", "CANCELLED")) {
                orders.emit(id, "inventory-commands", "ReleaseStock", Map.of());
                orders.emit(id, "order-events", "OrderCancelled", Map.of("reason", e.getReason()));
            }
        }
    }

    private boolean firstTime(String eventId) {
        return jdbc.sql("INSERT INTO processed_events (event_id) VALUES (?) ON CONFLICT DO NOTHING")
                .param(UUID.fromString(eventId)).update() == 1;
    }

    /** Przejscie tylko z oczekiwanego stanu, wiec spoznione zdarzenia sa ignorowane. */
    private boolean move(UUID id, String from, String to) {
        return jdbc.sql("UPDATE orders SET status = ?, version = version + 1 WHERE id = ? AND status = ?")
                .params(to, id, from).update() == 1;
    }
}
