package com.elihusmails.camelplayground.routes;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import com.elihusmails.camelplayground.quotes.Fixtures;
import com.elihusmails.camelplayground.weather.WeatherZones;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.camel.CamelContext;
import org.apache.camel.ProducerTemplate;
import org.apache.camel.builder.AdviceWith;
import org.apache.camel.component.kafka.KafkaConstants;
import org.apache.camel.component.mock.MockEndpoint;
import org.apache.camel.test.spring.junit6.CamelSpringBootTest;
import org.apache.camel.test.spring.junit6.UseAdviceWith;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * The weather alert routes together, with the NWS faked: the feed route publishes to
 * direct:weather-alerts in unit tests, which the persist route consumes, so a fetch
 * runs all the way into the (H2) table. Zone fetches are answered from saved zones
 * for Washington; the Oregon ones fail, as a fetch sometimes does.
 */
@CamelSpringBootTest
@SpringBootTest(properties = "weather-alerts.period=99999")
@UseAdviceWith
class WeatherAlertRoutesTest {

    private static final JsonMapper JSON = JsonMapper.builder().build();
    private static final String FLOOD = "urn:oid:2.49.0.1.840.0.600145a04434759e6dde6f36b8bdf43c86177cf4.001.1";
    private static final String STORM = "urn:oid:2.49.0.1.840.0.bc34fd5281bee057ed8f4ddc1c149f12cf91edf4.004.1";
    private static final String SURF = "urn:oid:2.49.0.1.840.0.1b89e4b6b732f8b79fac81fafa82f0b2bc545f68.001.2";
    private static final String ZONES = "https://api.weather.gov/zones/forecast/";

    /** What the fake alerts fetch returns. */
    private static final AtomicReference<String> feed = new AtomicReference<>();
    /** How many times each zone was fetched. */
    private static final Map<String, AtomicInteger> zoneFetches = new ConcurrentHashMap<>();

    @Autowired
    private CamelContext camelContext;

    @Autowired
    private ProducerTemplate producer;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private WeatherZones zones;

    @Autowired
    private MeterRegistry meters;

    private MockEndpoint deadLetters;

    @BeforeEach
    void setUp() throws Exception {
        if (!camelContext.getStatus().isStarted()) {
            AdviceWith.adviceWith(camelContext, WeatherAlertFeedRoute.ROUTE_ID, route -> {
                route.replaceFromWith("direct:fetch-weather-alerts");
                route.weaveById("fetch-weather-alerts").replace()
                    .process(exchange -> exchange.getMessage().setBody(feed.get()));
            });
            AdviceWith.adviceWith(camelContext, WeatherAlertFeedRoute.ZONES_ROUTE_ID, route ->
                route.weaveById("fetch-weather-zone").replace().process(exchange -> {
                    String url = exchange.getIn().getHeader("zoneUrl", String.class);
                    zoneFetches.computeIfAbsent(url, u -> new AtomicInteger()).incrementAndGet();
                    if (!url.startsWith(ZONES + "WAZ")) {
                        throw new java.io.IOException("Simulated failure fetching " + url);
                    }
                    exchange.getMessage().setBody(Fixtures.weatherZone(url.substring(ZONES.length())));
                }));
            camelContext.start();
            camelContext.getRouteController().startRoute(WeatherAlertFeedRoute.ROUTE_ID);
        }
        jdbc.update("DELETE FROM weather_alerts");
        jdbc.update("DELETE FROM weather_zones");
        zones.forget();
        zoneFetches.clear();
        feed.set(Fixtures.read(Fixtures.WEATHER_ALERTS));
        MockEndpoint.resetMocks(camelContext);
        deadLetters = camelContext.getEndpoint("mock:weather-alert-dead-letter", MockEndpoint.class);
    }

    @Test
    void savesEachActiveAlertWithItsArea() {
        producer.sendBody("direct:fetch-weather-alerts", null);

        Map<String, Object> flood = row(FLOOD);
        assertThat(flood.get("event_name")).isEqualTo("Flood Warning");
        assertThat(flood.get("geometry_source")).isEqualTo("alert");

        // The storm's two zones, fetched and merged into one outline
        Map<String, Object> storm = row(STORM);
        assertThat(storm.get("geometry_source")).isEqualTo("zones");
        JsonNode area = JSON.readTree((String) storm.get("geometry"));
        assertThat(area.get("type").asString()).isEqualTo("Polygon");
        assertThat(((Number) storm.get("west")).doubleValue()).isBetween(-119.54, -119.52);
        assertThat(((Number) storm.get("east")).doubleValue()).isBetween(-117.05, -117.03);
        assertThat(zoneFetches.get(ZONES + "WAZ035")).hasValue(1);
        assertThat(zoneFetches.get(ZONES + "WAZ036")).hasValue(1);

        // The surf advisory's zones could not be fetched: saved all the same, with no area
        Map<String, Object> surf = row(SURF);
        assertThat(surf.get("geometry")).isNull();
        assertThat(surf.get("zones")).isEqualTo(ZONES + "ORZ021 " + ZONES + "ORZ022");
        assertThat(deadLetters.getExchanges()).isEmpty();
    }

    @Test
    void publishesOnlyAlertsNotSavedYet() {
        producer.sendBody("direct:fetch-weather-alerts", null);
        double published = count("weather.alerts.published");

        producer.sendBody("direct:fetch-weather-alerts", null);

        assertThat(count("weather.alerts.published")).isEqualTo(published);
        assertThat(zoneFetches.get(ZONES + "WAZ035")).as("zones are kept, not fetched again").hasValue(1);
    }

    @Test
    void anAlertNoLongerActiveIsTombstonedAndDeleted() {
        producer.sendBody("direct:fetch-weather-alerts", null);
        double ended = count("weather.alerts.ended");
        double deleted = count("weather.alerts.deleted");

        // The surf advisory expires: it drops off the list of active alerts
        feed.set(withoutAlert(Fixtures.read(Fixtures.WEATHER_ALERTS), SURF));
        producer.sendBody("direct:fetch-weather-alerts", null);

        assertThat(ids()).containsExactlyInAnyOrder(FLOOD, STORM);
        assertThat(count("weather.alerts.ended")).isEqualTo(ended + 1);
        assertThat(count("weather.alerts.deleted")).isEqualTo(deleted + 1);
    }

    @Test
    void aRepeatedTombstoneDoesNoHarm() {
        producer.sendBodyAndHeader("direct:weather-alerts", null, KafkaConstants.KEY, "urn:oid:no-such-alert");

        assertThat(deadLetters.getExchanges()).isEmpty();
    }

    @Test
    void zonesKeptInTheDatabaseAreNotFetchedAgainAfterARestart() {
        producer.sendBody("direct:fetch-weather-alerts", null);
        jdbc.update("DELETE FROM weather_alerts");
        zones.forget(); // as a restart would

        producer.sendBody("direct:fetch-weather-alerts", null);

        assertThat(row(STORM).get("geometry_source")).isEqualTo("zones");
        assertThat(zoneFetches.get(ZONES + "WAZ035")).hasValue(1);
        // The failed ones were not kept, so they are tried again
        assertThat(zoneFetches.get(ZONES + "ORZ021")).hasValue(2);
    }

    @Test
    void deadLettersAnAlertThatCanNeverBeSaved() {
        producer.sendBodyAndHeader("direct:weather-alerts", "not JSON", KafkaConstants.KEY, "x");
        producer.sendBodyAndHeader("direct:weather-alerts", """
            {"id":"urn:oid:no-severity","event":"Fog","sent":"2026-12-19T00:00:00Z"}""",
            KafkaConstants.KEY, "urn:oid:no-severity");

        assertThat(deadLetters.getExchanges()).hasSize(2);
        assertThat(ids()).isEmpty();
    }

    private Map<String, Object> row(String id) {
        return jdbc.queryForMap("SELECT * FROM weather_alerts WHERE id = ?", id);
    }

    private List<String> ids() {
        return jdbc.queryForList("SELECT id FROM weather_alerts", String.class);
    }

    private double count(String counter) {
        return meters.get(counter).counter().count();
    }

    /** The feed with one alert taken out. */
    private static String withoutAlert(String feed, String id) {
        var root = (tools.jackson.databind.node.ObjectNode) JSON.readTree(feed);
        var features = (tools.jackson.databind.node.ArrayNode) root.get("features");
        for (int i = 0; i < features.size(); i++) {
            if (features.get(i).at("/properties/id").asString().equals(id)) {
                features.remove(i);
                break;
            }
        }
        return root.toString();
    }
}
