package com.elihusmails.camelplayground;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class CamelPlaygroundApplication {

    public static void main(String[] args) {
        SpringApplication.run(CamelPlaygroundApplication.class, args);
    }
}
