package com.elihusmails.camelplayground.earthquakes;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Turns a USGS GeoJSON feed (a FeatureCollection of Point features) into
 * Earthquake objects. Takes each feature as it is: a feature with missing fields
 * becomes an Earthquake with nulls, which the persist route rejects and
 * dead-letters, so a bad event is visible rather than silently dropped.
 *
 * Pure Java with no Camel types, so it can be unit tested on its own.
 * Format: https://earthquake.usgs.gov/earthquakes/feed/v1.0/geojson.php
 */
@Component("earthquakeFeedParser")
public class EarthquakeFeedParser {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    public List<Earthquake> parse(String geoJson) {
        JsonNode features = JSON.readTree(geoJson).path("features");
        List<Earthquake> earthquakes = new ArrayList<>();
        for (JsonNode feature : features) {
            earthquakes.add(toEarthquake(feature));
        }
        return earthquakes;
    }

    private static Earthquake toEarthquake(JsonNode feature) {
        JsonNode p = feature.path("properties");
        // GeoJSON order: longitude, latitude, then (in this feed) depth in km
        JsonNode coordinates = feature.path("geometry").path("coordinates");
        return new Earthquake(
            text(feature.path("id")),
            number(p.path("mag")),
            text(p.path("magType")),
            text(p.path("place")),
            epochMillis(p.path("time")),
            epochMillis(p.path("updated")),
            number(coordinates.path(0)),
            number(coordinates.path(1)),
            number(coordinates.path(2)),
            text(p.path("status")),
            text(p.path("type")),
            text(p.path("url")),
            text(p.path("alert")),
            p.path("tsunami").asInt(0) == 1,
            p.path("felt").isInt() ? p.path("felt").asInt() : null);
    }

    private static String text(JsonNode node) {
        return node.isString() ? node.asString() : null;
    }

    private static Double number(JsonNode node) {
        return node.isNumber() ? node.asDouble() : null;
    }

    private static Instant epochMillis(JsonNode node) {
        return node.isNumber() ? Instant.ofEpochMilli(node.asLong()) : null;
    }
}
