package library.util;

/**
 * Song counting that follows the "Combine linked songs" setting, so catalog and timeframe song counts match
 * the Songs list: with the setting on, every linked group counts as one song (versions of the same song are
 * one card there), otherwise each song counts on its own.
 *
 * <p>Queries write the tokens below where the song alias {@code s} is in scope and pass the SQL through
 * {@link #apply(String, boolean)}:
 * <ul>
 *   <li>{@value #KEY}: the value to COUNT(DISTINCT ...) for a song: its linked group, else the song itself</li>
 *   <li>{@value #JOIN}: the join that brings the song's linked group in (empty when the setting is off)</li>
 * </ul>
 */
public final class LinkedSongSql {

    public static final String KEY = "{SONG_KEY}";
    public static final String JOIN = "{SONG_LINK_JOIN}";

    /** Group ids are negated so they never collide with song ids. */
    private static final String COMBINED_KEY = "COALESCE(-slgm.group_id, s.id)";
    public static final String COMBINED_JOIN = " LEFT JOIN song_link_group_member slgm ON slgm.song_id = s.id ";

    private LinkedSongSql() {
    }

    public static String apply(String sql, boolean combineLinkedSongs) {
        return sql.replace(KEY, combineLinkedSongs ? COMBINED_KEY : "s.id")
                .replace(JOIN, combineLinkedSongs ? COMBINED_JOIN : " ");
    }

    /**
     * The key a song counts under in Java tallies: its linked group (negated) with the setting on, else its id.
     */
    public static java.util.function.IntUnaryOperator songKeys(org.springframework.jdbc.core.JdbcTemplate jdbcTemplate,
                                                               boolean combineLinkedSongs) {
        if (!combineLinkedSongs) {
            return id -> id;
        }
        java.util.Map<Integer, Integer> groups = new java.util.HashMap<>();
        jdbcTemplate.query("SELECT song_id, group_id FROM song_link_group_member",
                (org.springframework.jdbc.core.RowCallbackHandler) rs -> groups.put(rs.getInt(1), rs.getInt(2)));
        return id -> {
            Integer group = groups.get(id);
            return group != null ? -group : id;
        };
    }

    /** What a play's or chart entry's song id has to match to count for the song {@code s}: itself or any linked version. */
    public static String sameSong(boolean combineLinkedSongs) {
        return combineLinkedSongs
                ? "IN (SELECT s.id UNION ALL SELECT v.song_id FROM song_link_group_member o "
                        + "JOIN song_link_group_member v ON v.group_id = o.group_id WHERE o.song_id = s.id)"
                : "= s.id";
    }

    /**
     * Counts songs over rows that already hold one row per song (and period), matching {@code when} or all of
     * them when it is null. Combined, the linked songs are counted once per group, so only those few rows need a
     * distinct count instead of every song (needs {@link #COMBINED_JOIN}).
     */
    public static String rowCount(String when, boolean combineLinkedSongs) {
        String rows = when == null ? "COUNT(*)" : "SUM(CASE WHEN " + when + " THEN 1 ELSE 0 END)";
        if (!combineLinkedSongs) {
            return rows;
        }
        String group = when == null ? "slgm.group_id" : "CASE WHEN " + when + " THEN slgm.group_id END";
        return "(" + rows + " - COUNT(" + group + ") + COUNT(DISTINCT " + group + "))";
    }
}
