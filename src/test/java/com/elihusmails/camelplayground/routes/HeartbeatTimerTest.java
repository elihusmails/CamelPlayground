package com.elihusmails.camelplayground.routes;

import org.apache.camel.EndpointInject;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.MockEndpointsAndSkip;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * Lets the real timer run (at a fast period) to prove the route is wired up end to end.
 */
@CamelSpringBootTest
@SpringBootTest(properties = "heartbeat.period=100")
@MockEndpointsAndSkip("log:heartbeat")
class HeartbeatTimerTest {

    @EndpointInject("mock:log:heartbeat")
    private MockEndpoint log;

    @Test
    void timerFiresOnItsOwn() throws Exception {
        log.expectedMinimumMessageCount(2);
        log.allMessages().body().regex("Heartbeat #\\d+ at .*");
        log.setResultWaitTime(5000);

        log.assertIsSatisfied();
    }
}
