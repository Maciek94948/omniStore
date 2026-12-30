package com.omnistore.order;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.omnistore.contracts.OrderCreated;
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

@SpringBootTest(properties = {"outbox.initial-delay-ms=3600000", "spring.kafka.listener.auto-startup=false",
        "spring.kafka.properties.schema.registry.url=mock://outbox-test"})
@Testcontainers
class OutboxPublisherTest {
    @Container @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");
    @Container @ServiceConnection
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:3.8.0");

    @Autowired OrderService orders;
    @Autowired OutboxPublisher publisher;

    @Test
    void publishesOrderCreatedKeyedByOrderId() {
        var line = new PlaceOrderCommand.Line("MOUSE-1", 1);
        UUID id = orders.place("user", UUID.randomUUID(), new PlaceOrderCommand(List.of(line)));

        publisher.publish();

        Map<String, Object> config = Map.of(
                "bootstrap.servers", kafka.getBootstrapServers(),
                "group.id", "test", "auto.offset.reset", "earliest",
                "schema.registry.url", "mock://outbox-test", "specific.avro.reader", true);
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), avro(config))) {
            consumer.subscribe(List.of("order-events"));
            var records = consumer.poll(Duration.ofSeconds(15));
            var record = records.iterator().next();
            assertEquals(id.toString(), record.key());
            assertEquals(id.toString(), ((OrderCreated) record.value()).getOrderId());
        }
    }

    private static KafkaAvroDeserializer avro(Map<String, Object> config) {
        var deserializer = new KafkaAvroDeserializer();
        deserializer.configure(config, false);
        return deserializer;
    }
}
