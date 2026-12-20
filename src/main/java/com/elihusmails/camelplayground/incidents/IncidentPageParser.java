package com.elihusmails.camelplayground.incidents;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

import org.jsoup.Jsoup;
import org.jsoup.nodes.Element;
import org.jsoup.select.Elements;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Reads the incidents out of the 911 Center's live activity feed page: a table
 * with a row per incident in progress. Each row has three cells:
 * <ol>
 *   <li>the sequence number, then the creation time ("12/20/2026 4:26 pm", Eastern);</li>
 *   <li>the status, the type and the agencies sent (then the location again, for phones);</li>
 *   <li>the location ("SEYMOUR AVE, UTICA") and a "View On Map" link whose
 *       {@code data-lat} and {@code data-lng} hold its coordinates.</li>
 * </ol>
 * Pure Java with no Camel types, so it can be unit tested on its own.
 *
 * A page without the table fails, rather than reading as "no incidents": the feed
 * route would take that for every incident having closed. A row that can't be read
 * (no coordinates, say) is skipped and counted, so one bad row costs only itself.
 */
@Component("incidentPageParser")
public class IncidentPageParser {

    /** The page's times are local to Oneida County, with no zone given. */
    public static final ZoneId ZONE = ZoneId.of("America/New_York");

    private static final Logger LOG = LoggerFactory.getLogger(IncidentPageParser.class);

    // "12/20/2026 4:26 pm": lower-case am and pm, so parse case-insensitively
    private static final DateTimeFormatter CREATED = new DateTimeFormatterBuilder()
        .parseCaseInsensitive()
        .appendPattern("M/d/yyyy h:mm a")
        .toFormatter(Locale.US);

    /**
     * What one fetch of the page held.
     *
     * @param incidents the incidents that could be read, newest first, as listed
     * @param skipped   rows that could not be
     */
    public record Page(List<Incident> incidents, int skipped) {
    }

    /** @throws IllegalArgumentException if the page has no incident table */
    public Page parse(String html) {
        Element table = Jsoup.parse(html).selectFirst("table.standard-table");
        if (table == null) {
            throw new IllegalArgumentException("No incident table on the page: has the 911 Center changed it?");
        }
        List<Incident> incidents = new ArrayList<>();
        int skipped = 0;
        for (Element row : table.select("tbody > tr")) {
            try {
                incidents.add(toIncident(row));
            } catch (IllegalArgumentException | DateTimeParseException e) {
                skipped++;
                LOG.warn("Skipped an incident row: {}", e.getMessage());
            }
        }
        return new Page(List.copyOf(incidents), skipped);
    }

    private static Incident toIncident(Element row) {
        Elements cells = row.select("> td");
        if (cells.size() < 3) {
            throw new IllegalArgumentException("a row has " + cells.size() + " cells, not 3");
        }
        Elements when = cells.get(0).select("> div");
        Elements what = cells.get(1).select("> div");
        if (when.size() < 2 || what.size() < 3) {
            throw new IllegalArgumentException("a row is missing its number, time, status, type or agencies");
        }
        String sequenceNo = required(when.get(0).text(), "sequence number");
        Instant createdAt = LocalDateTime.parse(when.get(1).text().strip(), CREATED).atZone(ZONE).toInstant();

        Element place = cells.get(2);
        Element map = place.selectFirst("a.viewOnMap");
        Element locationText = place.selectFirst("div div");
        String location = required(locationText == null ? null : locationText.text(), "location of " + sequenceNo);
        if (map == null) {
            throw new IllegalArgumentException(sequenceNo + " has no map link");
        }
        double latitude = coordinate(map.attr("data-lat"), 90, sequenceNo);
        double longitude = coordinate(map.attr("data-lng"), 180, sequenceNo);

        String type = required(what.get(1).text(), "type of " + sequenceNo);
        String agencies = what.get(2).text().strip();
        return new Incident(Incident.idOf(sequenceNo, createdAt), sequenceNo, createdAt,
            what.get(0).text().strip(), type, agencies, location, townOf(location),
            IncidentCategory.of(type, agencies), latitude, longitude);
    }

    /** "SEYMOUR AVE, UTICA" is in UTICA; a location with no comma is all town. */
    static String townOf(String location) {
        int comma = location.lastIndexOf(',');
        return (comma < 0 ? location : location.substring(comma + 1)).strip();
    }

    private static String required(String text, String what) {
        if (text == null || text.isBlank()) {
            throw new IllegalArgumentException("no " + what);
        }
        return text.strip();
    }

    private static double coordinate(String value, double limit, String sequenceNo) {
        try {
            double d = Double.parseDouble(value);
            if (Math.abs(d) <= limit && d != 0) {
                return d;
            }
        } catch (NumberFormatException e) {
            // reported below
        }
        throw new IllegalArgumentException(sequenceNo + " has no usable coordinates: '" + value + "'");
    }
}
