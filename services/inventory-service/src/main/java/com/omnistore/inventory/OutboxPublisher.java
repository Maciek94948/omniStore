package com.omnistore.inventory;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.omnistore.contracts.StockReserved;
import com.omnistore.contracts.StockRejected;
import com.omnistore.contracts.StockReleased;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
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
            case "StockReserved" -> new StockReserved(eventId, orderId);
            case "StockRejected" -> new StockRejected(eventId, orderId, data.get("reason").asText());
            case "StockReleased" -> new StockReleased(eventId, orderId);
            default -> throw new IllegalStateException("Nieznany typ: " + event.type());
        };
    }
}
