package com.elihusmails.camelplayground.routes;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** One DeadLetterRoute per pipeline; Camel picks up RouteBuilder beans. */
@Configuration
public class DeadLetterRoutes {

    @Bean
    public DeadLetterRoute quoteDeadLetters() {
        return new DeadLetterRoute(DeadLetterRoute.QUOTES, "{{quotes.dlq-uri}}", "quotes.dead.lettered");
    }
}
