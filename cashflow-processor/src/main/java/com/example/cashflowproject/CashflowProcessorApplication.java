package com.example.cashflowproject;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication(scanBasePackages = {"com.example"})
public class CashflowProcessorApplication {

    public static void main(String[] args) {
        SpringApplication.run(CashflowProcessorApplication.class, args);
    }

}
