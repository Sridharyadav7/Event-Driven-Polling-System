package com.polling.config;

import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.common.config.SaslConfigs;
import org.apache.kafka.common.config.SslConfigs;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

import java.util.Locale;
import java.util.Map;

/**
 * Kafka client security settings shared by the Poll Service producer and any
 * other Kafka clients. Values are externalized through environment variables in
 * the production profile and are never logged.
 */
@Component
@ConfigurationProperties(prefix = "app.kafka.security")
public class KafkaSecurityProperties {

    private String protocol;
    private String saslMechanism;
    private String saslJaasConfig;
    private String saslUsername;
    private String saslPassword;
    private String sslTruststoreLocation;
    private String sslTruststorePassword;
    private String sslTruststoreType = "PKCS12";
    private String sslKeystoreLocation;
    private String sslKeystorePassword;
    private String sslKeyPassword;
    private String sslKeystoreType = "PKCS12";
    private String sslEndpointIdentificationAlgorithm = "HTTPS";

    public void applyTo(Map<String, Object> config) {
        if (!StringUtils.hasText(protocol)) {
            return;
        }

        String normalizedProtocol = protocol.trim().toUpperCase(Locale.ROOT);
        config.put(CommonClientConfigs.SECURITY_PROTOCOL_CONFIG, normalizedProtocol);

        if (normalizedProtocol.startsWith("SASL")) {
            if (StringUtils.hasText(saslMechanism)) {
                config.put(SaslConfigs.SASL_MECHANISM, saslMechanism);
            }
            String jaas = resolveJaasConfig();
            if (jaas != null) {
                config.put(SaslConfigs.SASL_JAAS_CONFIG, jaas);
            }
        }

        if (normalizedProtocol.contains("SSL")) {
            if (StringUtils.hasText(sslTruststoreLocation)) {
                config.put(SslConfigs.SSL_TRUSTSTORE_LOCATION_CONFIG, sslTruststoreLocation);
                if (StringUtils.hasText(sslTruststoreType)) {
                    config.put(SslConfigs.SSL_TRUSTSTORE_TYPE_CONFIG, sslTruststoreType);
                }
                if (StringUtils.hasText(sslTruststorePassword)) {
                    config.put(SslConfigs.SSL_TRUSTSTORE_PASSWORD_CONFIG, sslTruststorePassword);
                }
            }
            if (StringUtils.hasText(sslKeystoreLocation)) {
                config.put(SslConfigs.SSL_KEYSTORE_LOCATION_CONFIG, sslKeystoreLocation);
                if (StringUtils.hasText(sslKeystoreType)) {
                    config.put(SslConfigs.SSL_KEYSTORE_TYPE_CONFIG, sslKeystoreType);
                }
                if (StringUtils.hasText(sslKeystorePassword)) {
                    config.put(SslConfigs.SSL_KEYSTORE_PASSWORD_CONFIG, sslKeystorePassword);
                }
                if (StringUtils.hasText(sslKeyPassword)) {
                    config.put(SslConfigs.SSL_KEY_PASSWORD_CONFIG, sslKeyPassword);
                }
            }
            if (StringUtils.hasText(sslEndpointIdentificationAlgorithm)) {
                config.put(SslConfigs.SSL_ENDPOINT_IDENTIFICATION_ALGORITHM_CONFIG,
                        sslEndpointIdentificationAlgorithm);
            }
        }
    }

    private String resolveJaasConfig() {
        if (StringUtils.hasText(saslJaasConfig)) {
            return saslJaasConfig;
        }
        if (!StringUtils.hasText(saslMechanism)
                || !StringUtils.hasText(saslUsername)
                || !StringUtils.hasText(saslPassword)) {
            return null;
        }

        String loginModule = saslMechanism.toUpperCase(Locale.ROOT).startsWith("SCRAM")
                ? "org.apache.kafka.common.security.scram.ScramLoginModule"
                : "org.apache.kafka.common.security.plain.PlainLoginModule";

        return loginModule + " required username=\"" + escapeJaas(saslUsername)
                + "\" password=\"" + escapeJaas(saslPassword) + "\";";
    }

    private static String escapeJaas(String value) {
        return value.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    public String getProtocol() {
        return protocol;
    }

    public void setProtocol(String protocol) {
        this.protocol = protocol;
    }

    public String getSaslMechanism() {
        return saslMechanism;
    }

    public void setSaslMechanism(String saslMechanism) {
        this.saslMechanism = saslMechanism;
    }

    public String getSaslJaasConfig() {
        return saslJaasConfig;
    }

    public void setSaslJaasConfig(String saslJaasConfig) {
        this.saslJaasConfig = saslJaasConfig;
    }

    public String getSaslUsername() {
        return saslUsername;
    }

    public void setSaslUsername(String saslUsername) {
        this.saslUsername = saslUsername;
    }

    public String getSaslPassword() {
        return saslPassword;
    }

    public void setSaslPassword(String saslPassword) {
        this.saslPassword = saslPassword;
    }

    public String getSslTruststoreLocation() {
        return sslTruststoreLocation;
    }

    public void setSslTruststoreLocation(String sslTruststoreLocation) {
        this.sslTruststoreLocation = sslTruststoreLocation;
    }

    public String getSslTruststorePassword() {
        return sslTruststorePassword;
    }

    public void setSslTruststorePassword(String sslTruststorePassword) {
        this.sslTruststorePassword = sslTruststorePassword;
    }

    public String getSslTruststoreType() {
        return sslTruststoreType;
    }

    public void setSslTruststoreType(String sslTruststoreType) {
        this.sslTruststoreType = sslTruststoreType;
    }

    public String getSslKeystoreLocation() {
        return sslKeystoreLocation;
    }

    public void setSslKeystoreLocation(String sslKeystoreLocation) {
        this.sslKeystoreLocation = sslKeystoreLocation;
    }

    public String getSslKeystorePassword() {
        return sslKeystorePassword;
    }

    public void setSslKeystorePassword(String sslKeystorePassword) {
        this.sslKeystorePassword = sslKeystorePassword;
    }

    public String getSslKeyPassword() {
        return sslKeyPassword;
    }

    public void setSslKeyPassword(String sslKeyPassword) {
        this.sslKeyPassword = sslKeyPassword;
    }

    public String getSslKeystoreType() {
        return sslKeystoreType;
    }

    public void setSslKeystoreType(String sslKeystoreType) {
        this.sslKeystoreType = sslKeystoreType;
    }

    public String getSslEndpointIdentificationAlgorithm() {
        return sslEndpointIdentificationAlgorithm;
    }

    public void setSslEndpointIdentificationAlgorithm(String sslEndpointIdentificationAlgorithm) {
        this.sslEndpointIdentificationAlgorithm = sslEndpointIdentificationAlgorithm;
    }
}
