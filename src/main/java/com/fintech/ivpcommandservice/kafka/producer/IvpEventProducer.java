package com.fintech.ivpcommandservice.kafka.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fintech.ivpcommandservice.event.outbound.PlanCreatedEvent;
import com.fintech.ivpcommandservice.event.outbound.PlanExecutionCompletedEvent;
import com.fintech.ivpcommandservice.event.outbound.PlanOrderFilledEvent;
import com.fintech.ivpcommandservice.event.outbound.PlanOrderRejectedEvent;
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
public class IvpEventProducer {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${app.kafka.topics.ivp-events}")
    private String ivpEventsTopic;

    public void publishPlanCreated(PlanCreatedEvent event) {
        send(ivpEventsTopic, event.planId().toString(), "PlanCreated", event);
    }

    public void publishPlanOrderFilled(PlanOrderFilledEvent event) {
        send(ivpEventsTopic, event.planId().toString(), "PlanOrderFilled", event);
    }

    public void publishPlanOrderRejected(PlanOrderRejectedEvent event) {
        send(ivpEventsTopic, event.planId().toString(), "PlanOrderRejected", event);
    }

    public void publishPlanExecutionCompleted(PlanExecutionCompletedEvent event) {
        send(ivpEventsTopic, event.planId().toString(), "PlanExecutionCompleted", event);
    }

    private void send(String topic, String key, String eventType, Object payload) {
        try {
            String json = objectMapper.writeValueAsString(payload);
            ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, json);
            record.headers().add("eventType", eventType.getBytes(StandardCharsets.UTF_8));
            kafkaTemplate.send(record)
                    .whenComplete((result, ex) -> {
                        if (ex != null) {
                            log.error("Failed to publish {} to {}: {}", eventType, topic, ex.getMessage());
                        } else {
                            log.info("Published {} to {} [partition={}, offset={}]", eventType, topic,
                                    result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                        }
                    });
        } catch (JsonProcessingException e) {
            log.error("Failed to serialize {} event: {}", eventType, e.getMessage());
        }
    }
}

