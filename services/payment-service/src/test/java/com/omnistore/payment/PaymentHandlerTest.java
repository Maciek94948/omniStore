package com.omnistore.payment;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.omnistore.contracts.AuthorizePayment;
import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@SpringBootTest(properties = {"outbox.initial-delay-ms=3600000", "spring.kafka.listener.auto-startup=false"})
@Testcontainers
class PaymentHandlerTest {
    @Container @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired PaymentHandler handler;
    @Autowired JdbcClient jdbc;

    @Test
    void amountOverLimitFailsOnce() {
        var id = UUID.randomUUID().toString();
        var command = new AuthorizePayment(UUID.randomUUID().toString(), id, "13500.00");
        var record = new ConsumerRecord<String, Object>("payment-commands", 0, 0, id, command);

        handler.on(record);
        handler.on(record);

        assertEquals(1, jdbc.sql("SELECT count(*) FROM outbox_events WHERE type = 'PaymentFailed'")
                .query(Integer.class).single());
    }
}
