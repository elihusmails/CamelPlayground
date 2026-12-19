package com.elihusmails.camelplayground.routes;

import org.apache.camel.CamelContext;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.MockEndpointsAndSkip;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@CamelSpringBootTest
// A long period keeps this Spring context separate from HeartbeatTimerTest's cached one.
@SpringBootTest(properties = "heartbeat.period=60000")
@UseAdviceWith
@MockEndpointsAndSkip("log:heartbeat")
class HeartbeatRouteTest {

    @Autowired
    private CamelContext camelContext;

    @Test
    void heartbeatIsLoggedOnEachTimerTick() throws Exception {
        // Swap the timer for a direct endpoint so the test controls when ticks happen.
        AdviceWith.adviceWith(camelContext, HeartbeatRoute.ROUTE_ID,
            route -> route.replaceFromWith("direct:tick"));
        camelContext.start();

        MockEndpoint log = camelContext.getEndpoint("mock:log:heartbeat", MockEndpoint.class);
        log.expectedMessageCount(2);
        log.allMessages().body().startsWith("Heartbeat #");

        var producer = camelContext.createProducerTemplate();
        producer.sendBody("direct:tick", null);
        producer.sendBody("direct:tick", null);

        log.assertIsSatisfied();
    }
}
