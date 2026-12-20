package com.elihusmails.camelplayground.quotes;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import com.elihusmails.camelplayground.ComposeImages;
import com.elihusmails.camelplayground.routes.DeadLetterRoute;
import com.elihusmails.camelplayground.routes.PersistQuoteRoute;
import org.apache.camel.CamelContext;
import org.apache.camel.ConsumerTemplate;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.CannotGetJdbcConnectionException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * How the consumer handles failures, against a real Kafka broker and Postgres from
 * Testcontainers:
 * <ul>
 *   <li>a quote whose insert keeps failing because the database is unavailable is
 *       retried from Kafka until it is saved, and is never dead-lettered;</li>
 *   <li>a message that is not JSON goes to the dead-letter topic at once;</li>
 *   <li>a quote Postgres rejects (author too long for its column) goes to the
 *       dead-letter topic after a few retries;</li>
 *   <li>neither blocks the messages behind it.</li>
 * </ul>
 */
@CamelSpringBootTest
@SpringBootTest(properties = {
    "scraper.period=44444",
    "kafka-topics.declare=true", // as the app does, so topics get their declared partitions
    // Use Kafka again (the unit-test config swaps it for direct: and mock:), on topics of its own
    "quotes.topic=quotes-redelivery-it",
    "quotes.publish-uri=kafka:${quotes.topic}",
    "quotes.consume-uri=kafka:${quotes.topic}?groupId=redelivery-it&autoOffsetReset=earliest"
        + "&autoCommitEnable=false&allowManualCommit=true&breakOnFirstError=true",
    "quotes.dlq-uri=kafka:${quotes.topic}.dlq",
    "quotes.retry.delay=100",
})
@UseAdviceWith
@Testcontainers
class QuotesRedeliveryIT {

    /** More failures than the route's own redeliveries absorb, so Kafka must redeliver it. */
    private static final int INSERT_FAILURES = PersistQuoteRoute.MAXIMUM_REDELIVERIES + 2;

    private static final String TOPIC = "kafka:quotes-redelivery-it";
    private static final String DLQ = "kafka:quotes-redelivery-it.dlq?groupId=dlq-check&autoOffsetReset=earliest";
    private static final String AUTHOR = "Same Author";

    @Container
    @ServiceConnection
    static PostgreSQLContainer postgres = new PostgreSQLContainer(ComposeImages.of("postgres"));

    @Container
    static KafkaContainer kafka = new KafkaContainer(ComposeImages.of("kafka"));

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("camel.component.kafka.brokers", kafka::getBootstrapServers);
    }

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private ConsumerTemplate consumer;

    @Autowired
    private JdbcTemplate jdbc;

    /**
     * Stops the Kafka consumer the ConsumerTemplate opened on the dead-letter topic.
     * Left running, it holds up the JVM's exit when the tests are done.
     */
    @AfterEach
    void stopDeadLetterConsumer() throws Exception {
        consumer.stop();
    }

    @Test
    void outagesAreRetriedAndUnsavableMessagesAreDeadLettered() throws Exception {
        AtomicInteger insertAttempts = new AtomicInteger();
        AdviceWith.adviceWith(camelContext, PersistQuoteRoute.ROUTE_ID, route ->
            route.weaveById("insert-quote").before().process(exchange -> {
                if (insertAttempts.incrementAndGet() <= INSERT_FAILURES) {
                    // What camel-sql throws when it cannot get a connection from the pool
                    throw new CannotGetJdbcConnectionException("Simulated database outage");
                }
            }));
        camelContext.start();

        // All four go to one partition (same key), so they are consumed in order and
        // each blocks the ones behind it until it is saved or dead-lettered. A skipped
        // or lost message would show up as a missing row or dead letter.
        String tooLong = """
            {"text": "Too long.", "author": "%s", "tags": []}""".formatted("x".repeat(300));
        send("{\"text\": \"First.\", \"author\": \"Same Author\", \"tags\": []}");
        send("this is not JSON");
        send(tooLong);
        send("{\"text\": \"Second.\", \"author\": \"Same Author\", \"tags\": []}");

        awaitRowCount(2, Duration.ofSeconds(60));

        assertThat(jdbc.queryForList("SELECT text FROM quotes ORDER BY text", String.class))
            .containsExactly("First.", "Second.");
        assertThat(insertAttempts.get())
            .as("the failing insert was attempted again after the route gave up on it")
            .isGreaterThan(INSERT_FAILURES);

        Exchange notJson = consumer.receive(DLQ, 30_000);
        assertThat(notJson).as("first dead letter").isNotNull();
        assertThat(notJson.getIn().getBody(String.class)).isEqualTo("this is not JSON");
        assertThat(notJson.getIn().getHeader(KafkaConstants.KEY)).isEqualTo(AUTHOR);
        assertThat(notJson.getIn().getHeader(DeadLetterRoute.ERROR_HEADER, String.class))
            .startsWith("tools.jackson");
        assertThat(notJson.getIn().getHeader(DeadLetterRoute.SOURCE_HEADER, String.class))
            .isEqualTo("quotes-redelivery-it-0@1");

        Exchange rejected = consumer.receive(DLQ, 30_000);
        assertThat(rejected).as("second dead letter").isNotNull();
        assertThat(rejected.getIn().getBody(String.class)).isEqualTo(tooLong);
        assertThat(rejected.getIn().getHeader(DeadLetterRoute.ERROR_HEADER, String.class))
            .contains("DataIntegrityViolationException")
            .contains("value too long");

        assertThat(consumer.receive(DLQ, 2_000))
            .as("no other dead letters: the outage was retried, not dead-lettered").isNull();
    }

    private void send(String body) {
        producer.sendBodyAndHeader(TOPIC, body, KafkaConstants.KEY, AUTHOR);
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
