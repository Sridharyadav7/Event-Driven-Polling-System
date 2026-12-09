package com.polling.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.PathItem;
import io.swagger.v3.oas.models.security.SecurityScheme;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class OpenApiConfigTest {

    private final OpenApiConfig config = new OpenApiConfig();

    @Test
    void configuresHttpBearerJwtSecurityScheme() {
        OpenAPI openApi = config.pollServiceOpenAPI();

        SecurityScheme scheme = openApi.getComponents()
                .getSecuritySchemes()
                .get(OpenApiConfig.BEARER_AUTH_SCHEME);

        assertThat(scheme).isNotNull();
        assertThat(scheme.getType()).isEqualTo(SecurityScheme.Type.HTTP);
        assertThat(scheme.getScheme()).isEqualTo("bearer");
        assertThat(scheme.getBearerFormat()).isEqualTo("JWT");
    }

    @Test
    void addsSecurityOnlyToProtectedOperations() {
        OpenAPI openApi = config.pollServiceOpenAPI();
        openApi.path("/api/auth/register", new PathItem().post(new Operation()));
        openApi.path("/api/auth/login", new PathItem().post(new Operation()));
        openApi.path("/api/polls", new PathItem()
                .get(new Operation())
                .post(new Operation()));
        openApi.path("/api/polls/{pollId}", new PathItem().get(new Operation()));
        openApi.path("/api/polls/{pollId}/vote", new PathItem().post(new Operation()));

        config.applyBearerSecurityRequirement(openApi);

        assertThat(openApi.getPaths().get("/api/auth/register")
                .getPost().getSecurity()).isNullOrEmpty();
        assertThat(openApi.getPaths().get("/api/auth/login")
                .getPost().getSecurity()).isNullOrEmpty();
        assertThat(openApi.getPaths().get("/api/polls")
                .getGet().getSecurity()).isNullOrEmpty();
        assertThat(openApi.getPaths().get("/api/polls/{pollId}")
                .getGet().getSecurity()).isNullOrEmpty();

        assertThat(openApi.getPaths().get("/api/polls")
                .getPost().getSecurity()).hasSize(1);
        assertThat(openApi.getPaths().get("/api/polls")
                .getPost().getSecurity().get(0))
                .containsKey(OpenApiConfig.BEARER_AUTH_SCHEME);
        assertThat(openApi.getPaths().get("/api/polls/{pollId}/vote")
                .getPost().getSecurity()).hasSize(1);
        assertThat(openApi.getPaths().get("/api/polls/{pollId}/vote")
                .getPost().getSecurity().get(0))
                .containsKey(OpenApiConfig.BEARER_AUTH_SCHEME);
    }
}
