package com.elihusmails.camelplayground.weather;

import java.util.Locale;

/**
 * The NWS's severity scale, most severe first, with how each is drawn in Google
 * Earth. Colors are KML's aabbggrr; areas are filled half see-through so the map
 * shows underneath, and alerts that overlap build up.
 */
public enum Severity {
    EXTREME("Extreme", 4, "ff8000a0", "668000a0"),
    SEVERE("Severe", 3, "ff1e1ed2", "661e1ed2"),
    MODERATE("Moderate", 2, "ff0080f0", "550080f0"),
    MINOR("Minor", 1, "ff00c8f0", "4400c8f0"),
    UNKNOWN("Unknown", 0, "ff9c9c9c", "449c9c9c");

    /** As the NWS writes it. */
    public final String label;
    /** For comparisons: higher is more severe. */
    public final int rank;
    public final String lineColor;
    public final String fillColor;

    Severity(String label, int rank, String lineColor, String fillColor) {
        this.label = label;
        this.rank = rank;
        this.lineColor = lineColor;
        this.fillColor = fillColor;
    }

    /** The severity an alert gives, Unknown if it gives none or one not on the scale. */
    public static Severity of(String label) {
        for (Severity s : values()) {
            if (s.label.equalsIgnoreCase(label)) {
                return s;
            }
        }
        return UNKNOWN;
    }

    /** @throws IllegalArgumentException if the label is not on the scale */
    public static Severity parse(String label) {
        for (Severity s : values()) {
            if (s.label.equalsIgnoreCase(label.strip())) {
                return s;
            }
        }
        throw new IllegalArgumentException("minSeverity must be Extreme, Severe, Moderate, Minor or Unknown, not '"
            + label + "'");
    }

    public String styleId() {
        return "severity-" + name().toLowerCase(Locale.ROOT);
    }
}
