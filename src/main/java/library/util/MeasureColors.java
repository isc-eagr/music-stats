package library.util;

import java.util.Locale;
import java.util.Map;

/**
 * The app's colour per catalog measure (see "Measure colours" in AGENTS.md): genre violet, ethnicity yellow, language
 * teal, country tan. Values of one measure are shades of its colour ranked by size, the biggest at full strength fading
 * evenly to {@value #MIN_STRENGTH} for the last, laid over the dark card. Same hexes as the {@code --mc-*} variables in
 * static/css/global.css, which the CSS and static/js/measure-colors.js read.
 */
public final class MeasureColors {

    private static final Map<String, String> BASE = Map.of(
            "genre", "#c4b5fd", "subgenre", "#c4b5fd", "ethnicity", "#fde047", "language", "#5eead4", "country", "#e8c49a");
    /** Card background the shades are laid over. */
    private static final String CARD = "#111114";
    private static final double MIN_STRENGTH = 0.22;
    public static final String OTHER = "#71717a", UNKNOWN = "#52525b", EMPTY = "#26272d";

    private MeasureColors() {}

    /** Base colour of a measure ("genre", "ethnicity", "language", "country"; subgenre shares the genre violet), grey otherwise. */
    public static String base(String measure) {
        return BASE.getOrDefault(measure == null ? "" : measure.toLowerCase(Locale.ROOT), OTHER);
    }

    /** Shade {@code rank} (0 = biggest) of {@code count} ranked values of a measure, as an opaque hex. */
    public static String shade(String measure, int rank, int count) {
        double strength = count <= 1 ? 1 : 1 - (1 - MIN_STRENGTH) * Math.min(rank, count - 1) / (count - 1);
        return mix(base(measure), CARD, strength);
    }

    private static String mix(String top, String bottom, double strength) {
        StringBuilder out = new StringBuilder("#");
        for (int i = 1; i < 7; i += 2) {
            int a = Integer.parseInt(top.substring(i, i + 2), 16), b = Integer.parseInt(bottom.substring(i, i + 2), 16);
            out.append(String.format("%02x", Math.round(b + (a - b) * strength)));
        }
        return out.toString();
    }
}
