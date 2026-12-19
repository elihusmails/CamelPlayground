package com.elihusmails.camelplayground.iss;

import java.time.Instant;

import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Reads the answer of https://api.wheretheiss.at/v1/satellites/25544 (25544 is the
 * ISS's NORAD catalogue number), for example:
 * <pre>{"name":"iss","id":25544,"latitude":-51.62,"longitude":-65.15,"altitude":436.93,
 *  "velocity":27533.49,"visibility":"daylight","timestamp":1797720259,"units":"kilometers",...}</pre>
 */
@Component("issPositionParser")
public class IssPositionParser {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    /** @throws IllegalArgumentException if the answer has no time or position */
    public IssPosition parse(String json) {
        JsonNode node = JSON.readTree(json);
        for (String field : new String[] {"timestamp", "latitude", "longitude", "altitude", "velocity"}) {
            if (!node.path(field).isNumber()) {
                throw new IllegalArgumentException("No " + field + " in the ISS position: " + json);
            }
        }
        return new IssPosition(
            Instant.ofEpochSecond(node.get("timestamp").asLong()),
            node.get("latitude").asDouble(),
            node.get("longitude").asDouble(),
            node.get("altitude").asDouble(),
            node.get("velocity").asDouble(),
            node.path("visibility").asString(null));
    }
}
