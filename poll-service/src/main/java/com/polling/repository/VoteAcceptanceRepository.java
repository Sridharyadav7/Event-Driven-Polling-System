package com.polling.repository;

import com.polling.entity.VoteAcceptance;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;
import java.util.UUID;

@Repository
public interface VoteAcceptanceRepository extends JpaRepository<VoteAcceptance, UUID> {

    boolean existsByPollIdAndVoterId(UUID pollId, UUID voterId);

    Optional<VoteAcceptance> findByPollIdAndVoterId(UUID pollId, UUID voterId);
}
