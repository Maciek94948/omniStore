package com.omnistore.inventory;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.omnistore.contracts.ReserveLine;
import com.omnistore.contracts.ReserveStock;
import java.util.List;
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
class StockHandlerTest {
    @Container @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Autowired StockHandler handler;
    @Autowired JdbcClient jdbc;

    @Test
    void duplicateCommandReservesStockOnce() {
        var command = new ReserveStock(UUID.randomUUID().toString(), UUID.randomUUID().toString(),
                List.of(new ReserveLine("MOUSE-1", 3)));
        var record = new ConsumerRecord<String, Object>("inventory-commands", 0, 0, command.getOrderId(), command);

        handler.on(record);
        handler.on(record);

        assertEquals(7, jdbc.sql("SELECT available FROM stock WHERE sku = 'MOUSE-1'")
                .query(Integer.class).single());
    }
}
