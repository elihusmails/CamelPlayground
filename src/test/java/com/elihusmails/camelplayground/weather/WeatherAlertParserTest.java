package com.elihusmails.camelplayground.weather;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Instant;
import java.util.List;

import com.elihusmails.camelplayground.geo.BoundingBox;
import com.elihusmails.camelplayground.quotes.Fixtures;
import org.junit.jupiter.api.Test;

class WeatherAlertParserTest {

    private final List<WeatherAlert> alerts = new WeatherAlertParser().parse(Fixtures.read(Fixtures.WEATHER_ALERTS));

    @Test
    void readsEachAlert() {
        assertThat(alerts).extracting(WeatherAlert::event)
            .containsExactly("Flood Warning", "Winter Storm Warning", "High Surf Advisory");

        WeatherAlert storm = alerts.get(1);
        assertThat(storm.id()).isEqualTo("urn:oid:2.49.0.1.840.0.bc34fd5281bee057ed8f4ddc1c149f12cf91edf4.004.1");
        assertThat(storm.severity()).isEqualTo("Severe");
        assertThat(storm.areaDesc()).isEqualTo("Upper Columbia Basin; Spokane Area");
        assertThat(storm.senderName()).isEqualTo("NWS Spokane WA");
        // NWS times carry the office's offset; they become instants
        assertThat(storm.sent()).isEqualTo(Instant.parse("2026-12-19T21:29:00Z"));
        assertThat(storm.ends()).isEqualTo(Instant.parse("2026-12-21T15:00:00Z"));
        assertThat(storm.messageType()).isEqualTo("Alert");
    }

    @Test
    void keepsAnAlertsOwnPolygonWithItsBounds() {
        WeatherAlert flood = alerts.getFirst();

        assertThat(flood.geometry().get("type").asString()).isEqualTo("Polygon");
        assertThat(flood.geometrySource()).isEqualTo("alert");
        assertThat(flood.bounds()).isEqualTo(new BoundingBox(-82.38, 27.15, -82.26, 27.31));
        assertThat(flood.needsZoneGeometry()).isFalse();
    }

    @Test
    void anAlertWithoutAPolygonListsItsZones() {
        WeatherAlert storm = alerts.get(1);

        assertThat(storm.geometry()).isNull();
        assertThat(storm.bounds()).isNull();
        assertThat(storm.zones()).containsExactly(
            "https://api.weather.gov/zones/forecast/WAZ035", "https://api.weather.gov/zones/forecast/WAZ036");
        assertThat(storm.needsZoneGeometry()).isTrue();
    }

    @Test
    void readsAZone() {
        WeatherAlertParser.Zone zone = WeatherAlertParser.parseZone(Fixtures.weatherZone("WAZ036"));

        assertThat(zone.name()).isEqualTo("Spokane Area");
        assertThat(zone.outline().getNumPoints()).isEqualTo(312);
    }
}
