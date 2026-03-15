package com.fintech.ivpcommandservice.kafka.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fintech.ivpcommandservice.command.outbound.CreateOrderCommand;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderCommandProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${app.kafka.topics.order-commands}")
    private String orderCommandsTopic;

    public void publishCreateOrder(CreateOrderCommand command) {
        try {
            String json = objectMapper.writeValueAsString(command);
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(orderCommandsTopic, command.orderId().toString(), json);
            record.headers().add("commandType", "CreateOrder".getBytes(StandardCharsets.UTF_8));
            kafkaTemplate.send(record)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Failed to publish CreateOrder: {}", ex.getMessage());
                        } else {
                            log.info("Published CreateOrder to order-commands: orderId={}, instrument={}, amount={}",
                                    command.orderId(), command.instrument(), command.amount());
                        }
                    });
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize CreateOrder command: {}", e.getMessage());
        }
    }
}

