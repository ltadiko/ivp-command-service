package com.fintech.ivpcommandservice.handler;

import com.fintech.ivpcommandservice.command.inbound.CreatePlanCommand;
import com.fintech.ivpcommandservice.command.inbound.PlanInvestmentDto;
import com.fintech.ivpcommandservice.domain.model.InvestmentPlan;
import com.fintech.ivpcommandservice.domain.repository.InvestmentPlanRepository;
import com.fintech.ivpcommandservice.event.outbound.PlanCreatedEvent;
import com.fintech.ivpcommandservice.exception.InvalidCommandException;
import com.fintech.ivpcommandservice.kafka.producer.IvpEventProducer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class CreatePlanCommandHandlerTest {

    @Mock
    private InvestmentPlanRepository planRepository;

    @Mock
    private IvpEventProducer ivpEventProducer;

    @InjectMocks
    private CreatePlanCommandHandler handler;

    private static final UUID USER_ID = UUID.randomUUID();
    private static final List<PlanInvestmentDto> VALID_INVESTMENTS = List.of(
            new PlanInvestmentDto("AAPL", new BigDecimal("100.00")),
            new PlanInvestmentDto("GOOGL", new BigDecimal("50.00"))
    );

    private CreatePlanCommand validCommand() {
        return new CreatePlanCommand(USER_ID, "Monthly Tech", VALID_INVESTMENTS, 15, null);
    }

    // --- Happy path ---

    @Test
    void handle_validCommand_createsPlanAndEmitsEvent() {
        when(planRepository.existsById(any(UUID.class))).thenReturn(false);

        handler.handle(validCommand());

        ArgumentCaptor<InvestmentPlan> planCaptor = ArgumentCaptor.forClass(InvestmentPlan.class);
        verify(planRepository).save(planCaptor.capture());
        InvestmentPlan saved = planCaptor.getValue();
        assertThat(saved.getUserId()).isEqualTo(USER_ID);
        assertThat(saved.getName()).isEqualTo("Monthly Tech");
        assertThat(saved.getExecutionDay()).isEqualTo(15);
        assertThat(saved.getInvestments()).hasSize(2);

        ArgumentCaptor<PlanCreatedEvent> eventCaptor = ArgumentCaptor.forClass(PlanCreatedEvent.class);
        verify(ivpEventProducer).publishPlanCreated(eventCaptor.capture());
        PlanCreatedEvent event = eventCaptor.getValue();
        assertThat(event.planId()).isEqualTo(saved.getPlanId());
        assertThat(event.userId()).isEqualTo(USER_ID);
        assertThat(event.name()).isEqualTo("Monthly Tech");
        assertThat(event.investments()).hasSize(2);
        assertThat(event.eventId()).isNotNull();
        assertThat(event.timestamp()).isNotNull();
    }

    // --- Idempotency key ---

    @Test
    void handle_withIdempotencyKey_usesDeterministicUUID() {
        when(planRepository.existsById(any(UUID.class))).thenReturn(false);

        String key = "unique-key-abc";
        UUID expectedId = UUID.nameUUIDFromBytes(key.getBytes(StandardCharsets.UTF_8));
        CreatePlanCommand command = new CreatePlanCommand(USER_ID, "Test", VALID_INVESTMENTS, 1, key);

        handler.handle(command);

        ArgumentCaptor<InvestmentPlan> captor = ArgumentCaptor.forClass(InvestmentPlan.class);
        verify(planRepository).save(captor.capture());
        assertThat(captor.getValue().getPlanId()).isEqualTo(expectedId);
    }

    // --- Idempotent duplicate ---

    @Test
    void handle_duplicatePlan_skipsWithoutError() {
        when(planRepository.existsById(any(UUID.class))).thenReturn(true);

        handler.handle(validCommand());

        verify(planRepository, never()).save(any());
        verify(ivpEventProducer, never()).publishPlanCreated(any());
    }

    // --- Validation errors ---

    @Test
    void handle_nullUserId_throwsInvalidCommand() {
        CreatePlanCommand cmd = new CreatePlanCommand(null, "Test", VALID_INVESTMENTS, 15, null);

        assertThatThrownBy(() -> handler.handle(cmd))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("userId");
    }

    @Test
    void handle_blankName_throwsInvalidCommand() {
        CreatePlanCommand cmd = new CreatePlanCommand(USER_ID, "", VALID_INVESTMENTS, 15, null);

        assertThatThrownBy(() -> handler.handle(cmd))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("name");
    }

    @Test
    void handle_emptyInvestments_throwsInvalidCommand() {
        CreatePlanCommand cmd = new CreatePlanCommand(USER_ID, "Test", Collections.emptyList(), 15, null);

        assertThatThrownBy(() -> handler.handle(cmd))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("Investments");
    }

    @Test
    void handle_executionDay0_throwsInvalidCommand() {
        CreatePlanCommand cmd = new CreatePlanCommand(USER_ID, "Test", VALID_INVESTMENTS, 0, null);

        assertThatThrownBy(() -> handler.handle(cmd))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("Execution day");
    }

    @Test
    void handle_executionDay29_throwsInvalidCommand() {
        CreatePlanCommand cmd = new CreatePlanCommand(USER_ID, "Test", VALID_INVESTMENTS, 29, null);

        assertThatThrownBy(() -> handler.handle(cmd))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("Execution day");
    }

    @Test
    void handle_invalidInvestment_negativeAmount_throwsInvalidCommand() {
        List<PlanInvestmentDto> investments = List.of(
                new PlanInvestmentDto("AAPL", new BigDecimal("-10.00"))
        );
        CreatePlanCommand cmd = new CreatePlanCommand(USER_ID, "Test", investments, 15, null);

        assertThatThrownBy(() -> handler.handle(cmd))
                .isInstanceOf(InvalidCommandException.class)
                .hasMessageContaining("amount");
    }
}

