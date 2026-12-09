package com.voteprocessor.service;

import org.junit.jupiter.api.Test;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedisCounterServiceResultTest {

    private static final UUID OUTBOX_ID = UUID.randomUUID();

    @Test
    void resultOneMeansCounterWasIncremented() {
        assertThat(RedisCounterService.interpretResult(1L, OUTBOX_ID)).isTrue();
    }

    @Test
    void resultZeroMeansMarkerAlreadyExisted() {
        assertThat(RedisCounterService.interpretResult(0L, OUTBOX_ID)).isFalse();
    }

    @Test
    void negativeResultIsRejectedInsteadOfTreatedAsAlreadyApplied() {
        assertThatThrownBy(() -> RedisCounterService.interpretResult(-1L, OUTBOX_ID))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Unexpected Redis idempotent increment result");
    }

    @Test
    void unexpectedPositiveResultIsRejected() {
        assertThatThrownBy(() -> RedisCounterService.interpretResult(2L, OUTBOX_ID))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("expected 0 or 1");
    }

    @Test
    void nullResultIsRejected() {
        assertThatThrownBy(() -> RedisCounterService.interpretResult(null, OUTBOX_ID))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("returned no result");
    }
}
