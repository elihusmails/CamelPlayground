package com.elihusmails.camelplayground.fires;

import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Reads a NASA FIRMS active-fire CSV file, MODIS or VIIRS. Both have a header line
 * and the same columns but one: MODIS calls its brightness temperature
 * {@code brightness}, VIIRS {@code bright_ti4}, which is how the instrument is told.
 * <pre>
 * latitude,longitude,brightness,scan,track,acq_date,acq_time,satellite,confidence,version,bright_t31,frp,daynight
 * -21.01662,129.96426,453.37,1.29,1.13,2026-12-18,0739,A,100,6.1NRT,306.55,1087.61,D
 * </pre>
 * The files have no quoted fields, so a plain split on commas reads them. A line
 * that does not parse is skipped and logged, rather than losing the whole file.
 */
@Component("fireFeedParser")
public class FireFeedParser {

    private static final Logger LOG = LoggerFactory.getLogger(FireFeedParser.class);

    /** @throws IllegalArgumentException if the header lacks a column every detection needs */
    public List<FireDetection> parse(String csv) {
        String[] lines = csv.split("\r?\n");
        Map<String, Integer> column = new HashMap<>();
        String[] header = lines[0].strip().split(",");
        for (int i = 0; i < header.length; i++) {
            column.put(header[i], i);
        }
        for (String required : List.of("latitude", "longitude", "acq_date", "acq_time", "satellite")) {
            if (!column.containsKey(required)) {
                throw new IllegalArgumentException("Not a FIRMS file: no " + required + " column in " + lines[0]);
            }
        }
        boolean viirs = column.containsKey("bright_ti4");
        String brightness = viirs ? "bright_ti4" : "brightness";

        List<FireDetection> detections = new ArrayList<>();
        for (int n = 1; n < lines.length; n++) {
            if (lines[n].isBlank()) {
                continue;
            }
            String[] f = lines[n].strip().split(",", -1);
            try {
                String latitude = f[column.get("latitude")];
                String longitude = f[column.get("longitude")];
                String satellite = f[column.get("satellite")];
                String time = f[column.get("acq_time")];
                Instant acquiredAt = LocalDate.parse(f[column.get("acq_date")])
                    .atTime(LocalTime.of(Integer.parseInt(time) / 100, Integer.parseInt(time) % 100))
                    .toInstant(ZoneOffset.UTC);
                detections.add(new FireDetection(
                    satellite + " " + acquiredAt.toString().replace(":00Z", "Z") + " " + latitude + "," + longitude,
                    Double.parseDouble(latitude), Double.parseDouble(longitude), acquiredAt, satellite,
                    viirs ? "VIIRS" : "MODIS",
                    field(f, column, "confidence"),
                    number(field(f, column, brightness)),
                    number(field(f, column, "frp")),
                    field(f, column, "daynight")));
            } catch (RuntimeException e) {
                LOG.warn("Skipping FIRMS line {}, which does not parse ({}): {}", n + 1, e.getMessage(), lines[n]);
            }
        }
        return detections;
    }

    private static String field(String[] fields, Map<String, Integer> column, String name) {
        Integer i = column.get(name);
        return i == null || i >= fields.length || fields[i].isBlank() ? null : fields[i];
    }

    private static Double number(String value) {
        return value == null ? null : Double.parseDouble(value);
    }
}
