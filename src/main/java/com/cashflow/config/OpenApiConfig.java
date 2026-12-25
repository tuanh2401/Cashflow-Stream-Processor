package com.cashflow.config;

import io.swagger.v3.oas.models.OpenAPI;
import io.swagger.v3.oas.models.info.Info;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class OpenApiConfig {

    @Bean
    public OpenAPI cashFlowOpenApi() {
        return new OpenAPI()
                .info(new Info()
                        .title("CashFlow — HVT Post-Audit Engine API")
                        .version("1.0.0")
                        .description("High-Value Transaction Post-Audit Engine: kích hoạt hậu kiểm 1.000.000 giao dịch qua Kafka, theo dõi tiến độ realtime và reload cấu hình 4 luật AML (SINGLE_LIMIT, SLIDING_LIMIT, CUMULATIVE_LIMIT, MULE_ACCOUNT)."));
    }
}
