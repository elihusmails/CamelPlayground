package com.elihusmails.camelplayground.fires;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.elihusmails.camelplayground.db.SqlValues;

/**
 * One active-fire detection from NASA FIRMS: a satellite saw a hot spot in one
 * pixel (1 km for MODIS, 375 m for VIIRS) at one moment. A fire big enough shows
 * as many detections side by side, and again on each pass.
 *
 * Detections have no id of their own, so {@link #id()} is made from what makes one
 * unique: the satellite, the time and the place.
 *
 * @param id          satellite, time and position, such as "A 2026-12-18T07:39Z -21.01662,129.96426"
 * @param latitude    the pixel's centre
 * @param longitude   likewise
 * @param acquiredAt  when the satellite passed over, to the minute
 * @param satellite   A (Aqua) or T (Terra) for MODIS; N (Suomi NPP), N20 or N21 for VIIRS
 * @param instrument  MODIS or VIIRS
 * @param confidence  MODIS: 0 to 100; VIIRS: low, nominal or high
 * @param brightnessK brightness temperature of the pixel, in kelvin
 * @param frpMw       fire radiative power in megawatts: how intensely it burns
 * @param dayNight    D or N
 */
public record FireDetection(String id, double latitude, double longitude, Instant acquiredAt, String satellite,
                            String instrument, String confidence, Double brightnessK, Double frpMw,
                            String dayNight) {

    /** The named parameters of PersistFireRoute's MERGE. */
    public Map<String, Object> toSqlParameters() {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("id", id);
        row.put("latitude", latitude);
        row.put("longitude", longitude);
        row.put("acquiredAt", SqlValues.timestamp(acquiredAt));
        row.put("satellite", satellite);
        row.put("instrument", instrument);
        row.put("confidence", confidence);
        row.put("brightnessK", brightnessK);
        row.put("frpMw", frpMw);
        row.put("dayNight", dayNight);
        return row;
    }

    /** A row of the {@code fires} table, as camel-sql returns it. */
    public static FireDetection fromRow(Map<String, Object> row) {
        return new FireDetection(
            (String) row.get("id"),
            SqlValues.number(row.get("latitude")),
            SqlValues.number(row.get("longitude")),
            SqlValues.instant(row.get("acquired_at")),
            (String) row.get("satellite"),
            (String) row.get("instrument"),
            (String) row.get("confidence"),
            SqlValues.number(row.get("brightness_k")),
            SqlValues.number(row.get("frp_mw")),
            (String) row.get("day_night"));
    }

    public static List<FireDetection> fromRows(List<Map<String, Object>> rows) {
        return rows.stream().map(FireDetection::fromRow).toList();
    }
}
