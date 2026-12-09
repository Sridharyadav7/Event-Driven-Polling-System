package com.polling.entity;

import jakarta.persistence.*;
import lombok.*;
import org.hibernate.annotations.CreationTimestamp;

import java.time.Instant;
import java.util.UUID;

/**
 * Authoritative record that Poll Service accepted a vote.
 *
 * This is deliberately separate from {@link Vote}: the votes table remains the
 * Vote Processor projection used for results and Redis counters. The UNIQUE
 * constraint is the final guard against duplicate vote requests.
 */
@Entity
@Table(name = "vote_acceptances",
    uniqueConstraints = {
        @UniqueConstraint(name = "uk_vote_acceptances_poll_voter",
                columnNames = {"poll_id", "voter_id"})
    },
    indexes = {
        @Index(name = "idx_vote_acceptances_poll_id", columnList = "poll_id"),
        @Index(name = "idx_vote_acceptances_poll_option",
                columnList = "poll_id, option_id")
    }
)
@Getter @Setter @NoArgsConstructor @AllArgsConstructor @Builder
public class VoteAcceptance {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(name = "vote_id", updatable = false, nullable = false)
    private UUID voteId;

    @Column(name = "poll_id", nullable = false)
    private UUID pollId;

    @Column(name = "voter_id", nullable = false)
    private UUID voterId;

    @Column(name = "option_id", nullable = false, length = 100)
    private String optionId;

    @CreationTimestamp
    @Column(name = "created_at", updatable = false)
    private Instant createdAt;
}
