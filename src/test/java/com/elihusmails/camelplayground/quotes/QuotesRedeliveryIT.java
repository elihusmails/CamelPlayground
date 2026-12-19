package com.elihusmails.camelplayground.quotes;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import com.elihusmails.camelplayground.routes.PersistQuoteRoute;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Checks that a quote whose insert keeps failing is retried from Kafka instead of being
 * skipped: the consumer must not commit a message's offset until it has been saved. Also
 * checks that a message that can never be saved (bad JSON) is skipped rather than blocking
 * the messages behind it. Uses a real Kafka broker and Postgres from Testcontainers.
 */
@CamelSpringBootTest
@SpringBootTest(properties = {
    "scraper.period=44444",
    // Use Kafka again (the unit-test config swaps it for direct:), on a topic of its own
    "quotes.topic=quotes-redelivery-it",
    "quotes.publish-uri=kafka:${quotes.topic}",
    "quotes.consume-uri=kafka:${quotes.topic}?groupId=redelivery-it&autoOffsetReset=earliest"
        + "&autoCommitEnable=false&allowManualCommit=true&breakOnFirstError=true",
})
@UseAdviceWith
@Testcontainers
class QuotesRedeliveryIT {

    /** More failures than the route's own redeliveries absorb, so Kafka must redeliver it. */
    private static final int INSERT_FAILURES = PersistQuoteRoute.MAXIMUM_REDELIVERIES + 2;

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:17-alpine");

    @Container
    static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0");

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("camel.component.kafka.brokers", kafka::getBootstrapServers);
    }

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @Test
    void aQuoteWhoseInsertKeepsFailingIsRetriedUntilItIsSaved() throws Exception {
        AtomicInteger insertAttempts = new AtomicInteger();
        AdviceWith.adviceWith(camelContext, PersistQuoteRoute.ROUTE_ID, route ->
            route.weaveById("insert-quote").before().process(exchange -> {
                if (insertAttempts.incrementAndGet() <= INSERT_FAILURES) {
                    throw new IllegalStateException("Simulated database outage");
                }
            }));
        camelContext.start();

        // All three go to one partition (same key), so the first one blocks the other two
        // until it is saved, and a skipped or lost message would show up as a missing row.
        String topic = "kafka:quotes-redelivery-it";
        producer.sendBodyAndHeader(topic,
            "{\"text\": \"First.\", \"author\": \"Same Author\", \"tags\": []}",
            "kafka.KEY", "Same Author");
        producer.sendBodyAndHeader(topic, "this is not JSON", "kafka.KEY", "Same Author");
        producer.sendBodyAndHeader(topic,
            "{\"text\": \"Second.\", \"author\": \"Same Author\", \"tags\": []}",
            "kafka.KEY", "Same Author");

        awaitRowCount(2, Duration.ofSeconds(60));

        assertThat(jdbc.queryForList("SELECT text FROM quotes ORDER BY text", String.class))
            .containsExactly("First.", "Second.");
        assertThat(insertAttempts.get())
            .as("the failing insert was attempted again after the route gave up on it")
            .isGreaterThan(INSERT_FAILURES);
    }

    private void awaitRowCount(int expected, Duration timeout) throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        int rows = 0;
        while (System.nanoTime() < deadline) {
            rows = jdbc.queryForObject("SELECT count(*) FROM quotes", Integer.class);
            if (rows >= expected) {
                return;
            }
            Thread.sleep(250);
        }
        assertThat(rows).as("rows in quotes after %s", timeout).isEqualTo(expected);
    }
}
