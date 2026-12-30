package com.omnistore.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

@Service
public class OrderService {
    private final JdbcClient jdbc;
    private final TransactionTemplate tx;
    private final ObjectMapper json;

    public OrderService(JdbcClient jdbc, TransactionTemplate tx, ObjectMapper json) {
        this.jdbc = jdbc;
        this.tx = tx;
        this.json = json;
    }

    private record Existing(UUID id, String requestHash) {}

    public UUID place(String userId, UUID key, PlaceOrderCommand cmd) {
        String hash = hash(toJson(cmd));
        var existing = find(userId, key);
        if (existing.isEmpty()) {
            try {
                return tx.execute(s -> insert(userId, key, hash, cmd));
            } catch (DuplicateKeyException e) {
                // rownolegle zadanie z tym samym kluczem wygralo wyscig
                existing = find(userId, key);
                if (existing.isEmpty()) throw e;
            }
        }
        if (!existing.get().requestHash().equals(hash)) {
            throw new ResponseStatusException(HttpStatus.UNPROCESSABLE_ENTITY,
                    "Idempotency-Key uzyty z inna trescia");
        }
        return existing.get().id();
    }

    public OrderView get(String userId, UUID id) {
        return jdbc.sql("SELECT id, status, total FROM orders WHERE id = ? AND user_id = ?")
                .params(id, userId).query(OrderView.class).optional()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }

    private Optional<Existing> find(String userId, UUID key) {
        return jdbc.sql("SELECT id, request_hash FROM orders WHERE user_id = ? AND idempotency_key = ?")
                .params(userId, key).query(Existing.class).optional();
    }

    /** Zamowienie, pozycje i zdarzenie outbox w jednej transakcji. */
    private UUID insert(String userId, UUID key, String hash, PlaceOrderCommand cmd) {
        UUID orderId = UUID.randomUUID();
        BigDecimal total = BigDecimal.ZERO;
        var prices = new ArrayList<BigDecimal>();
        for (var line : cmd.items()) {
            BigDecimal price = jdbc.sql("SELECT price FROM product_prices WHERE sku = ?")
                    .param(line.sku()).query(BigDecimal.class).optional()
                    .orElseThrow(() -> new ResponseStatusException(
                            HttpStatus.UNPROCESSABLE_ENTITY, "Nieznany produkt: " + line.sku()));
            prices.add(price);
            total = total.add(price.multiply(BigDecimal.valueOf(line.quantity())));
        }
        jdbc.sql("""
                INSERT INTO orders (id, user_id, idempotency_key, request_hash, status, total)
                VALUES (?, ?, ?, ?, 'PENDING', ?)""")
                .params(orderId, userId, key, hash, total).update();
        for (int i = 0; i < prices.size(); i++) {
            var line = cmd.items().get(i);
            jdbc.sql("INSERT INTO order_items (order_id, sku, quantity, unit_price) VALUES (?, ?, ?, ?)")
                    .params(orderId, line.sku(), line.quantity(), prices.get(i)).update();
        }
        UUID eventId = UUID.randomUUID();
        String payload = toJson(Map.of("eventId", eventId, "orderId", orderId,
                "items", cmd.items(), "amount", total.toPlainString()));
        jdbc.sql("""
                INSERT INTO outbox_events (id, topic, message_key, type, payload)
                VALUES (?, 'order-events', ?, 'OrderCreated', CAST(? AS jsonb))""")
                .params(eventId, orderId.toString(), payload).update();
        emit(orderId, "inventory-commands", "ReserveStock", Map.of("items", cmd.items()));
        return orderId;
    }

    void emit(UUID orderId, String topic, String type, Map<String, Object> fields) {
        UUID eventId = UUID.randomUUID();
        var payload = new HashMap<>(fields);
        payload.put("eventId", eventId);
        payload.put("orderId", orderId);
        jdbc.sql("""
                INSERT INTO outbox_events (id, topic, message_key, type, payload)
                VALUES (?, ?, ?, ?, CAST(? AS jsonb))""")
                .params(eventId, topic, orderId.toString(), type, toJson(payload)).update();
    }

    private String toJson(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException(e);
        }
    }

    private static String hash(String body) {
        try {
            var digest = MessageDigest.getInstance("SHA-256").digest(body.getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
