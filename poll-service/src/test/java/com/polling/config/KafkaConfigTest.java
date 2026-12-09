package com.polling.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class KafkaConfigTest {

    @Test
    void voteCastTopicUsesAivenPartitionAndReplicationSettings() {
        NewTopic topic = new KafkaConfig(new KafkaSecurityProperties()).voteCastTopic();

        assertThat(topic.name()).isEqualTo(KafkaConfig.VOTE_CAST_TOPIC);
        assertThat(topic.numPartitions()).isEqualTo(2);
        assertThat(topic.replicationFactor()).isEqualTo((short) 2);
    }
}
