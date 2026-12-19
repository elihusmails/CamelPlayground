package com.elihusmails.camelplayground.geo;

/**
 * Checks for query parameters, with error messages that say what was wrong. They
 * throw IllegalArgumentException, which the REST routes answer with a 400.
 */
public final class QueryParameters {

    private QueryParameters() {
    }

    public static boolean blank(String value) {
        return value == null || value.isBlank();
    }

    /** A number from min to max. */
    public static double number(String value, double min, double max, String name) {
        try {
            double number = Double.parseDouble(value.strip());
            if (number >= min && number <= max) {
                return number;
            }
        } catch (NumberFormatException e) {
            // reported below
        }
        throw new IllegalArgumentException(name + " must be a number from " + format(min) + " to " + format(max)
            + ", not '" + value + "'");
    }

    /** A whole number from min to max, or {@code fallback} if the value is missing. */
    public static int whole(String value, int min, int max, int fallback, String name) {
        if (blank(value)) {
            return fallback;
        }
        try {
            long number = Long.parseLong(value.strip());
            if (number >= min && number <= max) {
                return (int) number;
            }
        } catch (NumberFormatException e) {
            // reported below
        }
        throw new IllegalArgumentException(name + " must be a whole number from " + min + " to " + max
            + ", not '" + value + "'");
    }

    private static String format(double d) {
        return d == Math.rint(d) ? String.valueOf((long) d) : String.valueOf(d);
    }
}
