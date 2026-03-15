package com.fintech.ivpcommandservice.integration;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fintech.ivpcommandservice.TestcontainersConfiguration;
import com.fintech.ivpcommandservice.domain.repository.InvestmentPlanRepository;
import com.fintech.ivpcommandservice.domain.repository.PlanExecutionRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.kafka.core.KafkaTemplate;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@SpringBootTest
@Import(TestcontainersConfiguration.class)
public abstract class BaseIntegrationTest {

    @Autowired
    protected KafkaTemplate<String, String> kafkaTemplate;

    @Autowired
    protected ObjectMapper objectMapper;

    @Autowired
    protected InvestmentPlanRepository planRepository;

    @Autowired
    protected PlanExecutionRepository executionRepository;

    @BeforeEach
    void cleanDatabase() {
        executionRepository.deleteAll();
        planRepository.deleteAll();
    }

    /**
     * Send a command to the ivp-commands topic with a commandType header.
     */
    protected void sendCommand(String commandType, Object command) throws Exception {
        String json = objectMapper.writeValueAsString(command);
        ProducerRecord<String, String> record = new ProducerRecord<>("ivp-commands", json);
        record.headers().add("commandType", commandType.getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).get(); // block until sent
    }

    /**
     * Send an event to the order-events topic with an eventType header.
     */
    protected void sendOrderEvent(String eventType, Object event) throws Exception {
        String json = objectMapper.writeValueAsString(event);
        ProducerRecord<String, String> record = new ProducerRecord<>("order-events", json);
        record.headers().add("eventType", eventType.getBytes(StandardCharsets.UTF_8));
        kafkaTemplate.send(record).get(); // block until sent
    }

    /**
     * Consume messages from a topic using a temporary consumer with a unique group.
     * Polls until expectedCount messages are received or timeout expires.
     */
    protected List<ConsumerRecord<String, String>> consumeFromTopic(String topic, int expectedCount, Duration timeout) {
        Map<String, Object> consumerProps = Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, TestcontainersConfiguration.kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, "test-consumer-" + UUID.randomUUID(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class
        );

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(Collections.singletonList(topic));

            List<ConsumerRecord<String, String>> records = new ArrayList<>();
            long deadline = System.currentTimeMillis() + timeout.toMillis();

            while (records.size() < expectedCount && System.currentTimeMillis() < deadline) {
                ConsumerRecords<String, String> polled = consumer.poll(Duration.ofMillis(200));
                polled.forEach(records::add);
            }

            return records;
        }
    }

    /**
     * Extract the eventType or commandType header from a ConsumerRecord.
     */
    protected String extractHeader(ConsumerRecord<String, String> record, String headerName) {
        var header = record.headers().lastHeader(headerName);
        return header != null ? new String(header.value(), StandardCharsets.UTF_8) : "";
    }
}

