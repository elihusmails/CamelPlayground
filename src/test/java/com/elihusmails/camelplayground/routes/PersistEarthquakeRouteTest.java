package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;

import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * The persist route with its real MERGE, on H2 (which has MERGE, unlike INSERT ...
 * ON CONFLICT): messages go straight to direct:earthquakes, dead letters to a mock.
 * EarthquakesStreamingIT runs the same against Kafka and Postgres.
 */
@CamelSpringBootTest
@SpringBootTest(properties = "earthquakes.period=66666")
class PersistEarthquakeRouteTest {

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    private MockEndpoint deadLetter;

    @BeforeEach
    void setUp() {
        jdbc.update("DELETE FROM earthquakes");
        MockEndpoint.resetMocks(camelContext);
        deadLetter = camelContext.getEndpoint("mock:earthquake-dead-letter", MockEndpoint.class);
    }

    @Test
    void savesANewEarthquake() {
        producer.sendBody("direct:earthquakes", json("e1", 4.2, "2026-12-19T10:00:00Z"));

        Map<String, Object> row = jdbc.queryForMap("SELECT * FROM earthquakes WHERE id = 'e1'");
        assertThat(row)
            .containsEntry("magnitude", 4.2)
            .containsEntry("longitude", -117.25)
            .containsEntry("latitude", 34.0)
            .containsEntry("status", "automatic")
            .containsEntry("tsunami", false);
        assertThat(deadLetter.getExchanges()).isEmpty();
    }

    @Test
    void aLaterRevisionReplacesTheSavedOneAndAnEarlierOneChangesNothing() {
        producer.sendBody("direct:earthquakes", json("e2", 4.2, "2026-12-19T10:00:00Z"));
        producer.sendBody("direct:earthquakes", json("e2", 4.5, "2026-12-19T11:00:00Z"));
        // Out of date: delivered late, or again
        producer.sendBody("direct:earthquakes", json("e2", 3.9, "2026-12-19T10:30:00Z"));

        assertThat(jdbc.queryForObject("SELECT count(*) FROM earthquakes", Integer.class)).isEqualTo(1);
        assertThat(jdbc.queryForObject("SELECT magnitude FROM earthquakes WHERE id = 'e2'", Double.class))
            .isEqualTo(4.5);
    }

    @Test
    void anEarthquakeWithNoPositionIsDeadLettered() {
        String noPosition = json("e3", 2.0, "2026-12-19T10:00:00Z").replace("\"latitude\":34.0,", "");
        producer.sendBody("direct:earthquakes", noPosition);

        assertThat(jdbc.queryForObject("SELECT count(*) FROM earthquakes", Integer.class)).isZero();
        assertThat(deadLetter.getExchanges()).hasSize(1);
        assertThat(deadLetter.getExchanges().getFirst().getIn().getBody(String.class)).isEqualTo(noPosition);
        assertThat(deadLetter.getExchanges().getFirst().getIn().getHeader(DeadLetterRoute.ERROR_HEADER, String.class))
            .contains("InvalidEarthquakeException").contains("no valid position");
    }

    @Test
    void aMessageThatIsNotJsonIsDeadLettered() {
        producer.sendBody("direct:earthquakes", "not an earthquake");

        assertThat(deadLetter.getExchanges()).extracting(e -> e.getIn().getBody(String.class))
            .containsExactly("not an earthquake");
    }

    /** An earthquake as the feed route would publish it. */
    static String json(String id, double magnitude, String updated) {
        return """
            {"id":"%s","magnitude":%s,"magnitudeType":"ml","place":"Near Loma Linda, CA",\
            "time":"2026-12-19T09:59:00Z","updated":"%s","longitude":-117.25,"latitude":34.0,\
            "depthKm":11.6,"status":"automatic","type":"earthquake","url":null,"alert":null,"tsunami":false}"""
            .formatted(id, magnitude, updated);
    }
}
