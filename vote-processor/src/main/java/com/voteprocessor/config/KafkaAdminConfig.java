package com.voteprocessor.config;

import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.HashMap;
import java.util.Map;

/**
 * Provides the single KafkaAdmin bean used for NewTopic and topic metadata
 * operations. Boot's auto-configured KafkaAdmin backs off because this bean is
 * present. The same externalized security settings used by producers and
 * consumers are applied here.
 */
@Configuration
@RequiredArgsConstructor
public class KafkaAdminConfig {

    private final KafkaSecurityProperties kafkaSecurityProperties;

    @Bean
    public KafkaAdmin kafkaAdmin(KafkaProperties properties,
                                 ObjectProvider<SslBundles> sslBundles) {
        Map<String, Object> config = new HashMap<>(
                properties.buildAdminProperties(sslBundles.getIfAvailable()));
        kafkaSecurityProperties.applyTo(config);

        KafkaAdmin admin = new KafkaAdmin(config);
        KafkaProperties.Admin adminProperties = properties.getAdmin();
        if (adminProperties.getCloseTimeout() != null) {
            admin.setCloseTimeout((int) adminProperties.getCloseTimeout().getSeconds());
        }
        if (adminProperties.getOperationTimeout() != null) {
            admin.setOperationTimeout((int) adminProperties.getOperationTimeout().getSeconds());
        }
        admin.setFatalIfBrokerNotAvailable(adminProperties.isFailFast());
        admin.setModifyTopicConfigs(adminProperties.isModifyTopicConfigs());
        admin.setAutoCreate(adminProperties.isAutoCreate());
        return admin;
    }
}
