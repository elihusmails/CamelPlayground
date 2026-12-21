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

    @Bean
    public DeadLetterRoute earthquakeDeadLetters() {
        return new DeadLetterRoute(DeadLetterRoute.EARTHQUAKES, "{{earthquakes.dlq-uri}}",
            "earthquakes.dead.lettered");
    }

    @Bean
    public DeadLetterRoute weatherAlertDeadLetters() {
        return new DeadLetterRoute(DeadLetterRoute.WEATHER_ALERTS, "{{weather-alerts.dlq-uri}}",
            "weather.alerts.dead.lettered");
    }

    @Bean
    public DeadLetterRoute fireDeadLetters() {
        return new DeadLetterRoute(DeadLetterRoute.FIRES, "{{fires.dlq-uri}}", "fires.dead.lettered");
    }

    @Bean
    public DeadLetterRoute incidentDeadLetters() {
        return new DeadLetterRoute(DeadLetterRoute.INCIDENTS, "{{incidents.dlq-uri}}", "incidents.dead.lettered");
    }

    @Bean
    public DeadLetterRoute incidentAlertDeadLetters() {
        return new DeadLetterRoute(DeadLetterRoute.INCIDENT_ALERTS, "{{incident-alerts.dlq-uri}}",
            "incident.alerts.dead.lettered");
    }
}
