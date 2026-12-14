package library.util;

import org.springframework.jdbc.core.JdbcTemplate;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.regex.Pattern;

/**
 * Finds the library artist of a Hot 100 / TRL / Vato's Cuntdown entry that is not linked to a library song,
 * from the credited artist name, so its gender, genre, ethnicity and the rest can come from that artist.
 * The whole credit is tried first (so "Earth, Wind &amp; Fire" stays one artist), then the lead artist before
 * "featuring", "&amp;", "x", "with" and the like. Matching ignores case and accents; a name shared by two
 * library artists is ambiguous and never matches.
 */
public final class ChartArtistNameResolver {

    /** A library artist: id, name, gender CSS class (gender-male / gender-female / null) and whether it has an image. */
    public record ArtistRef(int id, String name, String genderClass, boolean hasImage) {
    }

    private static final Pattern CREDIT_SEPARATOR = Pattern.compile(
            "\\s*(?:,|&|\\+|/|\\s(?:featuring|feat\\.?|ft\\.?|with|and|x|vs\\.?|duet with)\\s)\\s*",
            Pattern.CASE_INSENSITIVE);

    private final Map<String, ArtistRef> byName;
    private final Map<Integer, String> namesById;

    private ChartArtistNameResolver(Map<String, ArtistRef> byName, Map<Integer, String> namesById) {
        this.byName = byName;
        this.namesById = namesById;
    }

    public static ChartArtistNameResolver load(JdbcTemplate jdbcTemplate) {
        Map<String, ArtistRef> byName = new HashMap<>();
        Map<Integer, String> namesById = new HashMap<>();
        Set<String> ambiguous = new HashSet<>();
        jdbcTemplate.query("""
                SELECT a.id, a.name, LOWER(g.name) AS gender_name, CASE WHEN a.image IS NOT NULL THEN 1 ELSE 0 END AS has_image
                FROM Artist a
                LEFT JOIN Gender g ON g.id = a.gender_id
                """, rs -> {
            String name = rs.getString("name");
            namesById.put(rs.getInt("id"), name);
            String key = key(name);
            if (key == null || ambiguous.contains(key)) return;
            ArtistRef ref = new ArtistRef(rs.getInt("id"), name, ChartAggregationUtils.genderClass(rs.getString("gender_name")),
                    rs.getInt("has_image") == 1);
            if (byName.putIfAbsent(key, ref) != null) {
                byName.remove(key);
                ambiguous.add(key);
            }
        });
        return new ChartArtistNameResolver(byName, namesById);
    }

    /** The library name of an artist, or null for an unknown id. */
    public String nameOf(Integer artistId) {
        return artistId == null ? null : namesById.get(artistId);
    }

    /** The library artist credited on a chart entry, or null when the name matches none (or more than one). */
    public ArtistRef resolve(String creditedName) {
        String whole = key(creditedName);
        if (whole == null) return null;
        ArtistRef exact = byName.get(whole);
        if (exact != null) return exact;
        String lead = key(CREDIT_SEPARATOR.split(creditedName.trim(), 2)[0]);
        return lead == null || lead.equals(whole) ? null : byName.get(lead);
    }

    private static String key(String name) {
        String normalized = StringNormalizer.normalizeForImport(name);
        return normalized == null || normalized.isBlank() ? null : normalized.replaceAll("\\s+", " ");
    }
}
