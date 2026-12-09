package com.polling.config;

import io.lettuce.core.ClientOptions;
import io.lettuce.core.SslOptions;
import org.springframework.boot.autoconfigure.data.redis.LettuceClientConfigurationBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.util.StringUtils;

import java.io.File;
import java.net.URL;
import java.nio.file.Path;

/**
 * Applies Redis TLS to the actual Lettuce connection factory created by Spring
 * Boot. Local development leaves this disabled.
 */
@Configuration
public class RedisTlsConfig {

    @Bean
    public LettuceClientConfigurationBuilderCustomizer redisTlsCustomizer(
            RedisTlsProperties properties) {
        return builder -> {
            if (!properties.isTlsEnabled()) {
                return;
            }

            builder.useSsl();
            if (!StringUtils.hasText(properties.getTruststoreLocation())) {
                return;
            }

            try {
                SslOptions.Builder ssl = SslOptions.builder();
                if (StringUtils.hasText(properties.getTruststoreType())) {
                    ssl.keyStoreType(properties.getTruststoreType());
                }
                URL truststore = resolve(properties.getTruststoreLocation());
                if (StringUtils.hasText(properties.getTruststorePassword())) {
                    ssl.truststore(truststore, properties.getTruststorePassword());
                } else {
                    ssl.truststore(truststore);
                }
                builder.clientOptions(ClientOptions.builder()
                        .sslOptions(ssl.build())
                        .build());
            } catch (Exception e) {
                throw new IllegalStateException(
                        "Invalid Redis TLS truststore configuration", e);
            }
        };
    }

    private static URL resolve(String location) throws Exception {
        if (location.startsWith("classpath:")) {
            String resource = location.substring("classpath:".length());
            URL url = RedisTlsConfig.class.getClassLoader().getResource(resource);
            if (url == null) {
                throw new IllegalArgumentException("Redis TLS truststore not found on classpath");
            }
            return url;
        }
        if (location.startsWith("file:")) {
            return new URL(location);
        }
        return Path.of(location).toUri().toURL();
    }
}
