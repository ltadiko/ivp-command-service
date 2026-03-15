package com.fintech.ivpcommandservice.kafka.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fintech.ivpcommandservice.command.inbound.CreatePlanCommand;
import com.fintech.ivpcommandservice.command.inbound.ExecutePlanCommand;
import com.fintech.ivpcommandservice.command.inbound.IvpCommand;
import com.fintech.ivpcommandservice.exception.DuplicateExecutionException;
import com.fintech.ivpcommandservice.exception.InvalidCommandException;
import com.fintech.ivpcommandservice.exception.PlanNotFoundException;
import com.fintech.ivpcommandservice.handler.CreatePlanCommandHandler;
import com.fintech.ivpcommandservice.handler.ExecutePlanCommandHandler;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

@Component
@RequiredArgsConstructor
@Slf4j
public class IvpCommandConsumer {

    private final CreatePlanCommandHandler createPlanHandler;
    private final ExecutePlanCommandHandler executePlanHandler;
    private final ObjectMapper objectMapper;

    @KafkaListener(topics = "${app.kafka.topics.ivp-commands}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(ConsumerRecord<String, String> record) {
        log.info("Received ivp-commands message: key={}, partition={}, offset={}",
                record.key(), record.partition(), record.offset());
        try {
            IvpCommand command = deserialize(record);
            log.info("Deserialized command: {}", command.getClass().getSimpleName());
            dispatch(command);
        } catch (Exception e) {
            handleError(e, record);
        }
    }

    // Pattern matching switch on sealed interface - compiler enforces exhaustiveness
    private void dispatch(IvpCommand command) {
        switch (command) {
            case CreatePlanCommand cmd -> createPlanHandler.handle(cmd);
            case ExecutePlanCommand cmd -> executePlanHandler.handle(cmd);
        }
    }

    private IvpCommand deserialize(ConsumerRecord<String, String> record) throws Exception {
        String type = extractHeader(record, "commandType");
        return switch (type) {
            case "CreatePlan" -> objectMapper.readValue(record.value(), CreatePlanCommand.class);
            case "ExecutePlan" -> objectMapper.readValue(record.value(), ExecutePlanCommand.class);
            default -> inferFromPayload(record.value());
        };
    }

    private IvpCommand inferFromPayload(String payload) throws Exception {
        JsonNode node = objectMapper.readTree(payload);
        if (node.has("investments")) {
            return objectMapper.treeToValue(node, CreatePlanCommand.class);
        } else if (node.has("planId") && node.has("executionDate")) {
            return objectMapper.treeToValue(node, ExecutePlanCommand.class);
        }
        throw new IllegalArgumentException("Unknown command type: " + payload);
    }

    // Pattern matching switch on exception type (Java 21)
    private void handleError(Exception e, ConsumerRecord<String, String> record) {
        switch (e) {
            case InvalidCommandException ice ->
                    log.warn("Invalid command, skipping: {}", ice.getMessage());
            case PlanNotFoundException pnfe ->
                    log.warn("Plan not found, skipping: {}", pnfe.getMessage());
            case DuplicateExecutionException dee ->
                    log.info("Duplicate execution (idempotent), skipping: {}", dee.getMessage());
            case DataIntegrityViolationException dive ->
                    log.info("DB constraint violation (idempotent duplicate): {}", dive.getMessage());
            default ->
                    log.error("Unexpected error processing ivp-commands message: {}", record.value(), e);
        }
    }

    private String extractHeader(ConsumerRecord<?, ?> record, String headerName) {
        var header = record.headers().lastHeader(headerName);
        return header != null ? new String(header.value(), StandardCharsets.UTF_8) : "";
    }
}

