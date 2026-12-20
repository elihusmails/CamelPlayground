package com.elihusmails.camelplayground.incidents;

import java.time.Instant;

/**
 * How many incidents were created in one town in one hour, from Kafka Streams (see
 * IncidentCountsTopology).
 *
 * @param town        such as "UTICA"
 * @param windowStart the start of the hour
 * @param windowEnd   its end
 * @param count       incidents created in it
 * @param latitude    their mean position, to put the count on the map
 * @param longitude   likewise
 */
public record IncidentCount(String town, Instant windowStart, Instant windowEnd, long count, double latitude,
                            double longitude) {

    static IncidentCount of(String town, Instant windowStart, Instant windowEnd,
                            IncidentCountsTopology.TownTally tally) {
        long n = Math.max(tally.count(), 1);
        return new IncidentCount(town, windowStart, windowEnd, tally.count(), tally.latitudeSum() / n,
            tally.longitudeSum() / n);
    }
}
