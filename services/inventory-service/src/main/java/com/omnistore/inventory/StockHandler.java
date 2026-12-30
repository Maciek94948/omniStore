package com.omnistore.inventory;

import com.omnistore.contracts.ReleaseStock;
import com.omnistore.contracts.ReserveStock;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class StockHandler {
    private final JdbcClient jdbc;

    public StockHandler(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @RetryableTopic(attempts = "4", backoff = @Backoff(delay = 1000, multiplier = 2),
            retryTopicSuffix = "-inventory-retry", dltTopicSuffix = "-inventory-dlt",
            numPartitions = "6", replicationFactor = "1")
    @KafkaListener(topics = "inventory-commands")
    @Transactional
    public void on(ConsumerRecord<String, Object> record) {
        if (record.value() instanceof ReserveStock c && firstTime(c.getEventId())) {
            reserve(c);
        } else if (record.value() instanceof ReleaseStock c && firstTime(c.getEventId())) {
            release(c.getOrderId());
        }
    }

    private void reserve(ReserveStock command) {
        UUID orderId = UUID.fromString(command.getOrderId());
        boolean known = jdbc.sql("SELECT count(*) FROM reservations WHERE order_id = ?")
                .param(orderId).query(Integer.class).single() > 0;
        if (known) return;
        // posortowane SKU: stala kolejnosc blokad chroni przed deadlockiem
        var wanted = new TreeMap<String, Integer>();
        command.getItems().forEach(i -> wanted.merge(i.getSku(), i.getQuantity(), Integer::sum));
        for (var line : wanted.entrySet()) {
            int available = jdbc.sql("SELECT available FROM stock WHERE sku = ? FOR UPDATE")
                    .param(line.getKey()).query(Integer.class).optional().orElse(0);
            if (available < line.getValue()) {
                emit(orderId, "StockRejected", Map.of("reason", "Brak towaru: " + line.getKey()));
                return;
            }
        }
        jdbc.sql("INSERT INTO reservations (order_id, status) VALUES (?, 'RESERVED')").param(orderId).update();
        wanted.forEach((sku, quantity) -> {
            jdbc.sql("UPDATE stock SET available = available - ? WHERE sku = ?").params(quantity, sku).update();
            jdbc.sql("INSERT INTO reservation_items (order_id, sku, quantity) VALUES (?, ?, ?)")
                    .params(orderId, sku, quantity).update();
        });
        emit(orderId, "StockReserved", Map.of());
    }

    private void release(String id) {
        UUID orderId = UUID.fromString(id);
        int changed = jdbc.sql("UPDATE reservations SET status = 'RELEASED' WHERE order_id = ? AND status = 'RESERVED'")
                .param(orderId).update();
        if (changed == 0) return;
        jdbc.sql("""
                UPDATE stock s SET available = s.available + i.quantity
                FROM reservation_items i WHERE i.order_id = ? AND i.sku = s.sku""")
                .param(orderId).update();
        emit(orderId, "StockReleased", Map.of());
    }

    private boolean firstTime(String eventId) {
        return jdbc.sql("INSERT INTO processed_events (event_id) VALUES (?) ON CONFLICT DO NOTHING")
                .param(UUID.fromString(eventId)).update() == 1;
    }

    private void emit(UUID orderId, String type, Map<String, String> fields) {
        UUID eventId = UUID.randomUUID();
        String reason = fields.get("reason");
        jdbc.sql("""
                INSERT INTO outbox_events (id, topic, message_key, type, payload)
                VALUES (?, 'inventory-events', ?, ?, jsonb_strip_nulls(jsonb_build_object(
                    'eventId', ?::text, 'orderId', ?::text, 'reason', ?::text)))""")
                .params(eventId, orderId.toString(), type, eventId.toString(), orderId.toString(), reason)
                .update();
    }
}
