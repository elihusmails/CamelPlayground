package com.elihusmails.camelplayground.incidents;

import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * What kind of incident it is, for the map's colors and the API's filter.
 *
 * Medical and fire calls taken with the Priority Dispatch protocols have a code at
 * the start of their type: "06D02-BREATHING PROBLEMS" is protocol 6, determinant
 * level D, determinant 2. Protocols 1 to 37 are medical (MPDS), 51 to 81 fire
 * (FPDS). Other types are judged by the first agency sent.
 */
public enum IncidentCategory {

    POLICE("Police", "ffd18b2c"),
    FIRE("Fire", "ff2b39e0"),
    MEDICAL("Medical", "ff4fb33d"),
    OTHER("Other", "ff9e9e9e");

    /** "06D02-BREATHING PROBLEMS": protocol 06, level D, determinant 02. */
    static final Pattern DISPATCH_CODE = Pattern.compile("^(\\d{2})([A-EO])(\\d{2})\\b");

    /** For people: "Police". */
    public final String label;

    /** KML's aabbggrr color for its placemarks. */
    public final String kmlColor;

    IncidentCategory(String label, String kmlColor) {
        this.label = label;
        this.kmlColor = kmlColor;
    }

    public static IncidentCategory of(String type, String agencies) {
        Matcher code = DISPATCH_CODE.matcher(type == null ? "" : type);
        if (code.find()) {
            int protocol = Integer.parseInt(code.group(1));
            if (protocol >= 1 && protocol <= 37) {
                return MEDICAL;
            }
            if (protocol >= 51 && protocol <= 81) {
                return FIRE;
            }
        }
        String first = agencies == null ? "" : agencies.split(",")[0].toUpperCase(Locale.ROOT);
        if (first.contains("POLICE") || first.contains("SHERIFF") || first.contains("TROOPER")) {
            return POLICE;
        }
        if (first.contains("AMBULANCE") || first.contains("EMS") || first.contains("RESCUE")) {
            return MEDICAL;
        }
        if (first.contains("FIRE")) {
            return FIRE;
        }
        return OTHER;
    }

    /**
     * The determinant level of a Priority Dispatch code, A (least urgent) to E
     * (most), or null if the type has no code: "06D02-BREATHING PROBLEMS" is D.
     */
    public static String determinantLevel(String type) {
        Matcher code = DISPATCH_CODE.matcher(type == null ? "" : type);
        return code.find() ? code.group(2) : null;
    }
}
