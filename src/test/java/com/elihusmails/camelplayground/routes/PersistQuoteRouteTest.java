package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.elihusmails.camelplayground.quotes.Quote;
import org.apache.camel.CamelContext;
import org.apache.camel.CamelExecutionException;
import org.apache.camel.Exchange;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.CannotGetJdbcConnectionException;

/**
 * Tests the consumer route's wiring and error handling without Kafka or a database:
 * messages are sent straight to direct:quotes, dead letters go to mock:dead-letter
 * (see src/test/resources/config/application.yml), and the SQL step is replaced with
 * a mock that can be told to fail. direct: is synchronous, so everything has happened
 * by the time sendBody returns. QuotesStreamingIT and QuotesRedeliveryIT cover the
 * real Kafka topics and the real insert.
 */
@CamelSpringBootTest
@SpringBootTest(properties = "scraper.period=22222")
@UseAdviceWith
class PersistQuoteRouteTest {

    private static final String GOOD_JSON = """
        {"text": "Simple.", "author": "Someone", "tags": []}
        """;

    /** What the SQL step throws, if anything; read by the advice woven into the route. */
    private static final AtomicReference<RuntimeException> insertFailure = new AtomicReference<>();
    private static final AtomicInteger insertAttempts = new AtomicInteger();

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    private MockEndpoint sql;
    private MockEndpoint deadLetter;

    @BeforeEach
    void setUp() throws Exception {
        // The Spring context (and so this CamelContext) is shared by the tests in this class
        if (!camelContext.getStatus().isStarted()) {
            AdviceWith.adviceWith(camelContext, PersistQuoteRoute.ROUTE_ID, route ->
                route.weaveById("insert-quote").replace()
                    .process(exchange -> {
                        insertAttempts.incrementAndGet();
                        RuntimeException failure = insertFailure.get();
                        if (failure != null) {
                            throw failure;
                        }
                    })
                    .to("mock:sql"));
            camelContext.start();
        }
        MockEndpoint.resetMocks(camelContext);
        insertFailure.set(null);
        insertAttempts.set(0);
        sql = camelContext.getEndpoint("mock:sql", MockEndpoint.class);
        deadLetter = camelContext.getEndpoint("mock:dead-letter", MockEndpoint.class);
    }

    @Test
    void turnsJsonIntoANormalizedQuoteForTheSqlInsert() {
        // What the scrape route would have put on the topic, with untidy fields
        producer.sendBody("direct:quotes", """
            {"text": "  Simple   is better. ", "author": "Someone",
             "tags": ["Life", "advice", "life"]}
            """);

        assertThat(sql.getExchanges()).extracting(e -> e.getIn().getBody())
            .containsExactly(new Quote("Simple is better.", "Someone", List.of("advice", "life")));
        assertThat(deadLetter.getExchanges()).isEmpty();
    }

    @Test
    void aMessageThatIsNotJsonIsDeadLetteredWithoutRetrying() {
        producer.sendBody("direct:quotes", "this is not JSON");

        assertThat(insertAttempts).hasValue(0);
        Exchange dead = onlyDeadLetter();
        assertThat(dead.getIn().getBody(String.class)).isEqualTo("this is not JSON");
        assertThat(dead.getIn().getHeader(DeadLetterRoute.ERROR_HEADER, String.class))
            .startsWith("tools.jackson");
    }

    @Test
    void aQuoteWithNoAuthorIsDeadLetteredWithoutRetrying() {
        String noAuthor = """
            {"text": "Who said this?", "author": "  ", "tags": []}
            """;
        producer.sendBody("direct:quotes", noAuthor);

        assertThat(insertAttempts).hasValue(0);
        Exchange dead = onlyDeadLetter();
        assertThat(dead.getIn().getBody(String.class)).isEqualTo(noAuthor);
        assertThat(dead.getIn().getHeader(DeadLetterRoute.ERROR_HEADER, String.class))
            .contains("InvalidQuoteException").contains("no author");
    }

    @Test
    void anUnexpectedFailureIsRetriedAFewTimesThenDeadLettered() {
        insertFailure.set(new IllegalStateException("Something odd"));

        producer.sendBody("direct:quotes", GOOD_JSON);

        assertThat(insertAttempts).hasValue(1 + PersistQuoteRoute.MAXIMUM_REDELIVERIES_BEFORE_DLQ);
        Exchange dead = onlyDeadLetter();
        // The original message, not the Quote it had become by the time the insert failed
        assertThat(dead.getIn().getBody(String.class)).isEqualTo(GOOD_JSON);
        assertThat(dead.getIn().getHeader(DeadLetterRoute.ERROR_HEADER, String.class))
            .isEqualTo("java.lang.IllegalStateException: Something odd");
    }

    @Test
    void whenTheDatabaseIsDownTheMessageFailsBackToTheConsumerInsteadOfBeingDeadLettered() {
        insertFailure.set(new CannotGetJdbcConnectionException("Simulated database outage"));

        // From Kafka, this failure makes the consumer deliver the message again later
        assertThatThrownBy(() -> producer.sendBody("direct:quotes", GOOD_JSON))
            .isInstanceOf(CamelExecutionException.class)
            .hasRootCauseInstanceOf(CannotGetJdbcConnectionException.class);

        assertThat(insertAttempts).hasValue(1 + PersistQuoteRoute.MAXIMUM_REDELIVERIES);
        assertThat(deadLetter.getExchanges()).isEmpty();
    }

    private Exchange onlyDeadLetter() {
        assertThat(sql.getExchanges()).isEmpty();
        assertThat(deadLetter.getExchanges()).hasSize(1);
        return deadLetter.getExchanges().getFirst();
    }
}
