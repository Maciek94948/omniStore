package com.omnistore.order;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.omnistore.contracts.OrderCreated;
import com.omnistore.contracts.OrderLine;
import com.omnistore.contracts.ReserveStock;
import com.omnistore.contracts.ReserveLine;
import com.omnistore.contracts.AuthorizePayment;
import com.omnistore.contracts.OrderCancelled;
import com.omnistore.contracts.OrderConfirmed;
import com.omnistore.contracts.ReleaseStock;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;
import java.util.stream.StreamSupport;
import org.apache.avro.specific.SpecificRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class OutboxPublisher {
    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    @Configuration
    @EnableScheduling
    static class Scheduling {}

    private record Event(UUID id, String topic, String messageKey, String type, String payload) {}

    private final JdbcClient jdbc;
    private final KafkaTemplate<String, Object> kafka;
    private final ObjectMapper json;

    public OutboxPublisher(JdbcClient jdbc, KafkaTemplate<String, Object> kafka, ObjectMapper json) {
        this.jdbc = jdbc;
        this.kafka = kafka;
        this.json = json;
    }

    /** At-least-once: po awarii zdarzenie moze pojsc drugi raz, dlatego konsumenci sprawdzaja eventId. */
    @Scheduled(initialDelayString = "${outbox.initial-delay-ms:0}", fixedDelayString = "${outbox.delay-ms:500}")
    @Transactional
    public void publish() {
        var events = jdbc.sql("""
                SELECT id, topic, message_key, type, payload::text AS payload FROM outbox_events
                WHERE sent_at IS NULL ORDER BY created_at LIMIT 100 FOR UPDATE SKIP LOCKED""")
                .query(Event.class).list();
        for (var event : events) {
            try {
                kafka.send(event.topic(), event.messageKey(), toAvro(event)).get(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                // przerywamy, zeby nie wyprzedzic nieudanego zdarzenia
                log.warn("Nie wyslano zdarzenia {}", event.id(), e);
                return;
            }
            jdbc.sql("UPDATE outbox_events SET sent_at = now() WHERE id = ?").param(event.id()).update();
        }
    }

    private SpecificRecord toAvro(Event event) throws JsonProcessingException {
        JsonNode data = json.readTree(event.payload());
        String eventId = data.get("eventId").asText();
        String orderId = data.get("orderId").asText();
        return switch (event.type()) {
            case "OrderCreated" -> new OrderCreated(eventId, orderId,
                    lines(data).map(i -> new OrderLine(i.get("sku").asText(), i.get("quantity").asInt())).toList(),
                    data.get("amount").asText());
            case "ReserveStock" -> new ReserveStock(eventId, orderId,
                    lines(data).map(i -> new ReserveLine(i.get("sku").asText(), i.get("quantity").asInt())).toList());
            case "AuthorizePayment" -> new AuthorizePayment(eventId, orderId, data.get("amount").asText());
            case "OrderCancelled" -> new OrderCancelled(eventId, orderId, data.get("reason").asText());
            case "ReleaseStock" -> new ReleaseStock(eventId, orderId);
            case "OrderConfirmed" -> new OrderConfirmed(eventId, orderId);
            default -> throw new IllegalStateException("Nieznany typ: " + event.type());
        };
    }

    private static Stream<JsonNode> lines(JsonNode data) {
        return StreamSupport.stream(data.get("items").spliterator(), false);
    }
}
