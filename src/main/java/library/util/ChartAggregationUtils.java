package library.util;

import library.dto.FeaturedArtistRef;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

public final class ChartAggregationUtils {

    private ChartAggregationUtils() {
    }

    /**
     * A charted song's release date (yyyy-MM-dd), falling back to its album's, as a scalar subquery over a
     * CTE named {@code stats} with a {@code song_id} column (the Hot 100 / Cuntdown / TRL chart-history queries).
     */
    public static final String SONG_RELEASE_DATE_SQL =
            "(SELECT COALESCE(rs.release_date, ra.release_date) FROM song rs LEFT JOIN album ra ON ra.id = rs.album_id "
                    + "WHERE rs.id = stats.song_id)";

    /**
     * Map a lower-cased gender name to the CSS gender class used for styling.
     */
    public static String genderClass(String genderName) {
        if (genderName == null) {
            return null;
        }
        if (genderName.contains("female")) {
            return "gender-female";
        }
        if (genderName.contains("male")) {
            return "gender-male";
        }
        return null;
    }

    /**
     * Load featured artists for the given songs, keyed by song id (artists ordered by name).
     */
    public static Map<Integer, List<FeaturedArtistRef>> loadFeaturedArtistRefs(JdbcTemplate jdbcTemplate, List<Integer> songIds) {
        if (songIds == null || songIds.isEmpty()) {
            return Map.of();
        }
        String placeholders = songIds.stream().map(ignored -> "?").collect(Collectors.joining(","));
        String sql = """
            SELECT sfa.song_id,
                   a.id AS artist_id,
                   a.name AS artist_name,
                   LOWER(g.name) AS gender_name,
                   CASE WHEN a.image IS NOT NULL THEN 1 ELSE 0 END AS artist_has_image
            FROM SongFeaturedArtist sfa
            INNER JOIN Artist a ON a.id = sfa.artist_id
            LEFT JOIN Gender g ON g.id = a.gender_id
            WHERE sfa.song_id IN (%s)
            ORDER BY sfa.song_id ASC, a.name COLLATE NOCASE ASC
            """.formatted(placeholders);

        Map<Integer, List<FeaturedArtistRef>> refsBySongId = new LinkedHashMap<>();
        jdbcTemplate.query(sql, (rs) -> {
            FeaturedArtistRef ref = new FeaturedArtistRef(
                rs.getInt("artist_id"),
                rs.getString("artist_name"),
                genderClass(rs.getString("gender_name")),
                rs.getInt("artist_has_image") == 1
            );
            refsBySongId.computeIfAbsent(rs.getInt("song_id"), ignored -> new ArrayList<>()).add(ref);
        }, songIds.toArray());
        return refsBySongId;
    }

    public static String normalizeKeyPart(String value) {
        if (value == null) {
            return "";
        }
        return value.trim().toLowerCase(Locale.ROOT);
    }

    public static String pickPreferredDisplayValue(String currentValue, String candidateValue) {
        if (candidateValue == null || candidateValue.isBlank()) {
            return currentValue;
        }
        if (currentValue == null || currentValue.isBlank()) {
            return candidateValue;
        }

        int ignoreCase = candidateValue.compareToIgnoreCase(currentValue);
        if (ignoreCase < 0) {
            return candidateValue;
        }
        if (ignoreCase == 0 && candidateValue.compareTo(currentValue) < 0) {
            return candidateValue;
        }
        return currentValue;
    }

    public static String minDate(String currentValue, String candidateValue) {
        if (candidateValue == null || candidateValue.isBlank()) {
            return currentValue;
        }
        if (currentValue == null || currentValue.isBlank() || candidateValue.compareTo(currentValue) < 0) {
            return candidateValue;
        }
        return currentValue;
    }

    public static String maxDate(String currentValue, String candidateValue) {
        if (candidateValue == null || candidateValue.isBlank()) {
            return currentValue;
        }
        if (currentValue == null || currentValue.isBlank() || candidateValue.compareTo(currentValue) > 0) {
            return candidateValue;
        }
        return currentValue;
    }

    public static String safeLower(String value) {
        return value == null ? "" : value.toLowerCase(Locale.ROOT);
    }

    /**
     * Song scope of an artist detail page with its Main / Groups / Featured toggles: songs owned by
     * ownerIds (the artist and/or its groups) plus, when featuredArtistId is set, songs featuring that artist.
     * featuredFlag is a SELECT expression (1 when the song is in scope only as a featured song) and where the
     * condition; params lists the flag's parameters first, then the condition's. Null when the scope is empty.
     */
    public static ArtistSongScope artistSongScope(String songAlias, List<Integer> ownerIds, Integer featuredArtistId) {
        List<Integer> owners = ownerIds == null ? List.of() : ownerIds;
        if (owners.isEmpty() && featuredArtistId == null) {
            return null;
        }
        String ownerIn = songAlias + ".artist_id IN (" + String.join(",", java.util.Collections.nCopies(owners.size(), "?")) + ")";
        String featuredIn = songAlias + ".id IN (SELECT sfa.song_id FROM SongFeaturedArtist sfa WHERE sfa.artist_id = ?)";
        List<Object> params = new ArrayList<>();
        String flag;
        String where;
        if (owners.isEmpty()) {
            flag = "1";
            where = featuredIn;
            params.add(featuredArtistId);
        } else if (featuredArtistId == null) {
            flag = "0";
            where = ownerIn;
            params.addAll(owners);
        } else {
            flag = "CASE WHEN " + ownerIn + " THEN 0 ELSE 1 END";
            where = "(" + ownerIn + " OR " + featuredIn + ")";
            params.addAll(owners);
            params.addAll(owners);
            params.add(featuredArtistId);
        }
        return new ArtistSongScope(flag, where, params);
    }

    public record ArtistSongScope(String featuredFlag, String where, List<Object> params) {
    }
}