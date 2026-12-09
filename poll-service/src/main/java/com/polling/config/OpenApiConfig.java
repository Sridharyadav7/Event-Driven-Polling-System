package com.polling.config;

import io.swagger.v3.oas.models.Components;
import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.info.Info;
import io.swagger.v3.oas.models.security.SecurityRequirement;
import io.swagger.v3.oas.models.security.SecurityScheme;
import org.springdoc.core.customizers.OpenApiCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.Map;

/**
 * OpenAPI/Swagger configuration for JWT Bearer authentication.
 *
 * The security requirement is applied only to operations that are protected by
 * SecurityConfig. Public auth endpoints and GET poll endpoints stay unsecured in
 * the generated OpenAPI document, matching the actual runtime authorization.
 */
@Configuration
public class OpenApiConfig {

    static final String BEARER_AUTH_SCHEME = "bearerAuth";

    @Bean
    public OpenAPI pollServiceOpenAPI() {
        return new OpenAPI()
                .info(new Info()
                        .title("Event-Driven Polling System API")
                        .description("Poll management, voting, and live results")
                        .version("1.0.0"))
                .components(new Components()
                        .addSecuritySchemes(BEARER_AUTH_SCHEME, new SecurityScheme()
                                .name(BEARER_AUTH_SCHEME)
                                .type(SecurityScheme.Type.HTTP)
                                .scheme("bearer")
                                .bearerFormat("JWT")));
    }

    @Bean
    public OpenApiCustomizer bearerAuthOpenApiCustomizer() {
        return this::applyBearerSecurityRequirement;
    }

    void applyBearerSecurityRequirement(OpenAPI openApi) {
        if (openApi.getPaths() == null) {
            return;
        }

        openApi.getPaths().forEach((path, pathItem) -> {
            for (Map.Entry<PathItem.HttpMethod, Operation> entry
                    : pathItem.readOperationsMap().entrySet()) {
                if (!isPublic(path, entry.getKey())) {
                    entry.getValue().addSecurityItem(
                            new SecurityRequirement().addList(BEARER_AUTH_SCHEME));
                }
            }
        });
    }

    /**
     * Mirrors the public matchers in SecurityConfig:
     * - all /api/auth/** endpoints
     * - all GET /api/polls/** endpoints
     * - actuator health/prometheus endpoints
     *
     * Everything else is authenticated.
     */
    private boolean isPublic(String path, PathItem.HttpMethod method) {
        if (path.startsWith("/api/auth/")) {
            return true;
        }
        if (method == PathItem.HttpMethod.GET && path.startsWith("/api/polls")) {
            return true;
        }
        return path.equals("/actuator/health") || path.equals("/actuator/prometheus");
    }
}
