package com.voteprocessor.outbox;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxRelayPropertiesValidationTest {

    private Validator validator;

    @BeforeEach
    void setUp() {
        validator = Validation.buildDefaultValidatorFactory().getValidator();
    }

    private Set<ConstraintViolation<OutboxRelayProperties>> violations(
            OutboxRelayProperties properties) {
        return validator.validate(properties);
    }

    private boolean hasViolation(Set<ConstraintViolation<OutboxRelayProperties>> violations,
                                 String propertyPath) {
        return violations.stream()
                .anyMatch(violation -> violation.getPropertyPath().toString().equals(propertyPath));
    }

    @Test
    void defaultConfigurationIsValid() {
        assertThat(violations(new OutboxRelayProperties())).isEmpty();
    }

    @Test
    void validCustomConfigurationPasses() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setEnabled(false);
        properties.setBatchSize(1);
        properties.setMaxRetries(1);
        properties.setBaseBackoffMs(1L);
        properties.setMaxBackoffMs(1L);
        properties.setStaleClaimTimeoutMs(0L);
        properties.setPollIntervalMs(1L);
        properties.setIdempotencyMarkerTtlMs(0L);

        assertThat(violations(properties)).isEmpty();
    }

    @Test
    void zeroBatchSizeFails() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setBatchSize(0);

        assertThat(hasViolation(violations(properties), "batchSize")).isTrue();
    }

    @Test
    void zeroMaxRetriesFails() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setMaxRetries(0);

        assertThat(hasViolation(violations(properties), "maxRetries")).isTrue();
    }

    @Test
    void negativeBackoffValuesFail() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setBaseBackoffMs(-1L);
        properties.setMaxBackoffMs(-1L);

        Set<ConstraintViolation<OutboxRelayProperties>> violations = violations(properties);
        assertThat(hasViolation(violations, "baseBackoffMs")).isTrue();
        assertThat(hasViolation(violations, "maxBackoffMs")).isTrue();
    }

    @Test
    void negativeStaleTimeoutFails() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setStaleClaimTimeoutMs(-1L);

        assertThat(hasViolation(violations(properties), "staleClaimTimeoutMs")).isTrue();
    }

    @Test
    void zeroPollingIntervalFails() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setPollIntervalMs(0L);

        assertThat(hasViolation(violations(properties), "pollIntervalMs")).isTrue();
    }

    @Test
    void negativeExplicitTtlFails() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setIdempotencyMarkerTtlMs(-1L);

        assertThat(hasViolation(violations(properties), "idempotencyMarkerTtlMs")).isTrue();
    }

    @Test
    void maxBackoffSmallerThanBaseBackoffFails() {
        OutboxRelayProperties properties = new OutboxRelayProperties();
        properties.setBaseBackoffMs(100L);
        properties.setMaxBackoffMs(50L);

        Set<ConstraintViolation<OutboxRelayProperties>> violations = violations(properties);
        assertThat(violations)
                .anyMatch(violation -> violation.getMessage()
                        .contains("maxBackoffMs must be greater than or equal to baseBackoffMs"));
    }
}
