package com.voteprocessor.outbox;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.jdbc.AutoConfigureTestDatabase;
import org.springframework.boot.test.autoconfigure.jdbc.JdbcTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import javax.sql.DataSource;
import java.sql.PreparedStatement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Verifies the PostgreSQL-specific claim/recovery/fencing SQL against a real
 * PostgreSQL instance (FOR UPDATE SKIP LOCKED, UPDATE ... RETURNING).
 */
@JdbcTest
@AutoConfigureTestDatabase(replace = AutoConfigureTestDatabase.Replace.NONE)
@Testcontainers
@ActiveProfiles("test")
@Import(OutboxRelayRepository.class)
class OutboxRelayRepositoryTest {

    @Container
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine")
            .withDatabaseName("testdb")
            .withUsername("testuser")
            .withPassword("testpass");

    @DynamicPropertySource
    static void props(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);
    }

    private static final String INSERT_SQL = """
            INSERT INTO outbox_events
                (id, event_id, event_type, payload, status, retry_count,
                 created_at, next_retry_at, claimed_at, claim_token)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    @Autowired
    JdbcTemplate jdbcTemplate;

    @Autowired
    DataSource dataSource;

    @Autowired
    OutboxRelayRepository repository;

    @BeforeEach
    void cleanTable() {
        jdbcTemplate.update("DELETE FROM outbox_events");
    }

    @Test
    void claimBatchClaimsOnlyEligiblePendingRows() {
        Instant now = Instant.now();
        UUID eligible = insertEvent("PENDING", now.minusSeconds(1), null, null);
        UUID future = insertEvent("PENDING", now.plusSeconds(3600), null, null);
        UUID alreadyProcessing = insertEvent(
                "PROCESSING", now, now, UUID.randomUUID());

        UUID claimToken = UUID.randomUUID();
        List<ClaimedOutboxEvent> claimed = repository.claimBatch(10, now, claimToken);

        assertThat(claimed).hasSize(1);
        assertThat(claimed.get(0).id()).isEqualTo(eligible);
        assertThat(claimed.get(0).retryCount()).isZero();
        assertThat(claimed.get(0).eventType()).isEqualTo("VOTE_COUNTER_INCREMENT");

        assertThat(statusOf(eligible)).isEqualTo("PROCESSING");
        assertThat(claimTokenOf(eligible)).isEqualTo(claimToken);
        assertThat(statusOf(future)).isEqualTo("PENDING");
        assertThat(statusOf(alreadyProcessing)).isEqualTo("PROCESSING");
    }

    @Test
    void markDoneIsFencedByClaimToken() {
        Instant now = Instant.now();
        UUID id = UUID.randomUUID();
        UUID ownerToken = UUID.randomUUID();
        insertEvent(id, "PROCESSING", now, now, ownerToken);

        int staleUpdate = repository.markDone(id, UUID.randomUUID(), now);
        assertThat(staleUpdate).isZero();
        assertThat(statusOf(id)).isEqualTo("PROCESSING");
        assertThat(claimTokenOf(id)).isEqualTo(ownerToken);

        int ownerUpdate = repository.markDone(id, ownerToken, now);
        assertThat(ownerUpdate).isOne();
        assertThat(statusOf(id)).isEqualTo("DONE");
        assertThat(claimTokenOf(id)).isNull();
    }

    @Test
    void markFailedIsFencedAndIncrementsRetryCount() {
        Instant now = Instant.now();
        UUID id = UUID.randomUUID();
        UUID ownerToken = UUID.randomUUID();
        insertEvent(id, "PROCESSING", now, now, ownerToken);

        int staleUpdate = repository.markFailed(
                id, UUID.randomUUID(), "PENDING", now.plusSeconds(1), now, "boom");
        assertThat(staleUpdate).isZero();
        assertThat(retryCountOf(id)).isZero();

        Instant nextRetry = now.plusSeconds(1);
        int ownerUpdate = repository.markFailed(
                id, ownerToken, "PENDING", nextRetry, now, "boom");
        assertThat(ownerUpdate).isOne();
        assertThat(statusOf(id)).isEqualTo("PENDING");
        assertThat(retryCountOf(id)).isEqualTo(1);
        assertThat(claimTokenOf(id)).isNull();
    }

    @Test
    void recoverStaleResetsOnlyAbandonedProcessingRowsAndConsumesRetryBudget() {
        Instant now = Instant.now();
        UUID stale = insertEvent(
                "PROCESSING", now, now.minusSeconds(600), UUID.randomUUID());
        UUID fresh = insertEvent(
                "PROCESSING", now, now.minusSeconds(10), UUID.randomUUID());

        List<StaleRecoveryResult> recovered = repository.recoverStale(
                now.minusSeconds(300), now, 10);

        assertThat(recovered).hasSize(1);
        assertThat(recovered.get(0).id()).isEqualTo(stale);
        assertThat(recovered.get(0).status()).isEqualTo("PENDING");
        assertThat(statusOf(stale)).isEqualTo("PENDING");
        assertThat(claimTokenOf(stale)).isNull();
        assertThat(retryCountOf(stale)).isEqualTo(1);
        assertThat(statusOf(fresh)).isEqualTo("PROCESSING");
        assertThat(claimTokenOf(fresh)).isNotNull();
        assertThat(retryCountOf(fresh)).isZero();
    }

    @Test
    void recoverStaleParksRepeatedlyCrashingWorkerAsFailed() {
        Instant now = Instant.now();
        UUID exhausted = insertEvent(
                "PROCESSING", now, now.minusSeconds(600), UUID.randomUUID(), 4);

        List<StaleRecoveryResult> recovered = repository.recoverStale(
                now.minusSeconds(300), now, 5);

        assertThat(recovered).hasSize(1);
        assertThat(recovered.get(0).status()).isEqualTo("FAILED");
        assertThat(statusOf(exhausted)).isEqualTo("FAILED");
        assertThat(retryCountOf(exhausted)).isEqualTo(5);
        assertThat(claimTokenOf(exhausted)).isNull();
    }

    @Test
    @Transactional(propagation = Propagation.NOT_SUPPORTED)
    void concurrentRelayWorkersDoNotClaimTheSameActiveEvent() throws Exception {
        UUID id = insertEvent("PENDING", Instant.now().minusSeconds(1), null, null);
        DataSourceTransactionManager transactionManager =
                new DataSourceTransactionManager(dataSource);
        TransactionTemplate workerA = new TransactionTemplate(transactionManager);
        TransactionTemplate workerB = new TransactionTemplate(transactionManager);

        CountDownLatch aClaimed = new CountDownLatch(1);
        CountDownLatch releaseA = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<List<ClaimedOutboxEvent>> first = pool.submit(() -> workerA.execute(status -> {
                List<ClaimedOutboxEvent> claimed = repository.claimBatch(
                        10, Instant.now(), UUID.randomUUID());
                aClaimed.countDown();
                try {
                    releaseA.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return claimed;
            }));

            assertThat(aClaimed.await(5, TimeUnit.SECONDS)).isTrue();

            List<ClaimedOutboxEvent> second = workerB.execute(status ->
                    repository.claimBatch(10, Instant.now(), UUID.randomUUID()));
            assertThat(second).isEmpty();

            releaseA.countDown();
            assertThat(first.get(5, TimeUnit.SECONDS)).hasSize(1);
        } finally {
            releaseA.countDown();
            pool.shutdownNow();
        }

        assertThat(statusOf(id)).isEqualTo("PROCESSING");
    }

    private UUID insertEvent(String status, Instant nextRetryAt,
                             Instant claimedAt, UUID claimToken) {
        UUID id = UUID.randomUUID();
        insertEvent(id, status, nextRetryAt, claimedAt, claimToken, 0);
        return id;
    }

    private UUID insertEvent(String status, Instant nextRetryAt,
                             Instant claimedAt, UUID claimToken, int retryCount) {
        UUID id = UUID.randomUUID();
        insertEvent(id, status, nextRetryAt, claimedAt, claimToken, retryCount);
        return id;
    }

    private void insertEvent(UUID id, String status, Instant nextRetryAt,
                             Instant claimedAt, UUID claimToken) {
        insertEvent(id, status, nextRetryAt, claimedAt, claimToken, 0);
    }

    private void insertEvent(UUID id, String status, Instant nextRetryAt,
                             Instant claimedAt, UUID claimToken, int retryCount) {
        jdbcTemplate.update(connection -> {
            PreparedStatement ps = connection.prepareStatement(INSERT_SQL);
            ps.setObject(1, id);
            ps.setObject(2, UUID.randomUUID());
            ps.setString(3, "VOTE_COUNTER_INCREMENT");
            ps.setString(4, "{}");
            ps.setString(5, status);
            ps.setInt(6, retryCount);
            ps.setTimestamp(7, Timestamp.from(Instant.now()));
            ps.setTimestamp(8, Timestamp.from(nextRetryAt));
            if (claimedAt == null) {
                ps.setNull(9, Types.TIMESTAMP);
            } else {
                ps.setTimestamp(9, Timestamp.from(claimedAt));
            }
            if (claimToken == null) {
                ps.setNull(10, Types.OTHER);
            } else {
                ps.setObject(10, claimToken);
            }
            return ps;
        });
    }

    private String statusOf(UUID id) {
        return jdbcTemplate.queryForObject(
                "SELECT status FROM outbox_events WHERE id = ?", String.class, id);
    }

    private UUID claimTokenOf(UUID id) {
        return jdbcTemplate.queryForObject(
                "SELECT claim_token FROM outbox_events WHERE id = ?", UUID.class, id);
    }

    private int retryCountOf(UUID id) {
        Integer retryCount = jdbcTemplate.queryForObject(
                "SELECT retry_count FROM outbox_events WHERE id = ?", Integer.class, id);
        return retryCount == null ? 0 : retryCount;
    }
}
