package com.cashflow.v3.api;

import static org.hamcrest.Matchers.containsString;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.cashflow.v3.config.OpenApiConfig;
import com.cashflow.v3.processor.AuditOrchestrationService;
import org.junit.jupiter.api.Test;
import org.springdoc.core.configuration.SpringDocConfiguration;
import org.springdoc.core.properties.SpringDocConfigProperties;
import org.springdoc.core.properties.SwaggerUiConfigProperties;
import org.springdoc.core.properties.SwaggerUiOAuthProperties;
import org.springdoc.webmvc.core.configuration.SpringDocWebMvcConfiguration;
import org.springdoc.webmvc.ui.SwaggerConfig;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(AuditController.class)
@Import({
        GlobalExceptionHandler.class,
        OpenApiConfig.class
})
@EnableConfigurationProperties({
        SpringDocConfigProperties.class,
        SwaggerUiConfigProperties.class,
        SwaggerUiOAuthProperties.class
})
@ImportAutoConfiguration({
        SpringDocConfiguration.class,
        SpringDocWebMvcConfiguration.class,
        SwaggerConfig.class
})
class OpenApiSwaggerTest {

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private AuditOrchestrationService orchestrationService;

    @Test
    void openApiDocs_exposesCashFlowV3MetadataAndAllFourAuditEndpoints() throws Exception {
        mockMvc.perform(get("/v3/api-docs"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.openapi").exists())
                .andExpect(jsonPath("$.info.title").value("CashFlow V3 — HVT Post-Audit Engine API"))
                .andExpect(jsonPath("$.info.version").value("3.0.0"))
                .andExpect(jsonPath("$.paths['/api/v3/audit/start'].post.summary").exists())
                .andExpect(jsonPath("$.paths['/api/v3/audit/status'].get.summary").exists())
                .andExpect(jsonPath("$.paths['/api/v3/audit/config'].get.summary").exists())
                .andExpect(jsonPath("$.paths['/api/v3/audit/config/reload'].post.summary").exists())
                .andExpect(jsonPath("$.components.schemas.AuditStartRequest.properties.batchName.example")
                        .value("HVT-SHIFT-08H"))
                .andExpect(jsonPath("$.components.schemas.AuditStartRequest.properties.totalTransactions.example")
                        .value(1000000));
    }

    @Test
    void swaggerUi_redirectsAndServesInteractiveSwaggerHtml() throws Exception {
        mockMvc.perform(get("/swagger-ui.html"))
                .andExpect(status().is3xxRedirection());

        mockMvc.perform(get("/swagger-ui/index.html"))
                .andExpect(status().isOk())
                .andExpect(content().string(containsString("swagger-ui")));
    }
}
