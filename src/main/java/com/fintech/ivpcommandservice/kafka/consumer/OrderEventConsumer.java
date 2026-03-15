package com.fintech.ivpcommandservice.kafka.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fintech.ivpcommandservice.event.inbound.OrderEvent;
import com.fintech.ivpcommandservice.event.inbound.OrderExecutedEvent;
import com.fintech.ivpcommandservice.event.inbound.OrderFailedEvent;
import com.fintech.ivpcommandservice.handler.OrderEventHandler;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventConsumer {

    private final OrderEventHandler orderEventHandler;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "${app.kafka.topics.order-events}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord<String, String> record) {
        log.info("Received order-events message: key={}, partition={}, offset={}",
                record.key(), record.partition(), record.offset());
        try {
            OrderEvent event = deserialize(record);
            log.info("Deserialized event: {}", event.getClass().getSimpleName());
            dispatch(event);
        } catch (Exception e) {
            log.error("Error processing order-events message: {}", record.value(), e);
        }
    }

    // Pattern matching switch on sealed interface - compiler enforces exhaustiveness
    private void dispatch(OrderEvent event) {
        switch (event) {
            case OrderExecutedEvent evt -> orderEventHandler.handleOrderExecuted(evt);
            case OrderFailedEvent evt -> orderEventHandler.handleOrderFailed(evt);
        }
    }

    private OrderEvent deserialize(ConsumerRecord<String, String> record) throws Exception {
        String type = extractHeader(record, "eventType");
        return switch (type) {
            case "OrderExecuted" -> objectMapper.readValue(record.value(), OrderExecutedEvent.class);
            case "OrderFailed" -> objectMapper.readValue(record.value(), OrderFailedEvent.class);
            default -> inferFromPayload(record.value());
        };
    }

    private OrderEvent inferFromPayload(String payload) throws Exception {
        JsonNode node = objectMapper.readTree(payload);
        if (node.has("reason")) {
            return objectMapper.treeToValue(node, OrderFailedEvent.class);
        }
        return objectMapper.treeToValue(node, OrderExecutedEvent.class);
    }

    private String extractHeader(ConsumerRecord<?, ?> record, String headerName) {
        var header = record.headers().lastHeader(headerName);
        return header != null ? new String(header.value(), StandardCharsets.UTF_8) : "";
    }
}

