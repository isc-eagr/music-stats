package library.dto;

import java.util.HashMap;
import java.util.Map;

/**
 * Item counts of a filtered catalog list (Artists, Albums or Songs) per effective gender, genre, ethnicity,
 * language and country, override chain included. A null key is an item without that value.
 */
public record CatalogBreakdownCounts(Map<Integer, Long> gender, Map<Integer, Long> genre, Map<Integer, Long> ethnicity,
                                     Map<Integer, Long> language, Map<String, Long> country) {

    public static CatalogBreakdownCounts empty() {
        return new CatalogBreakdownCounts(Map.of(), Map.of(), Map.of(), Map.of(), Map.of());
    }

    /** Collects one row per (gender, genre, ethnicity, language, country) combination. */
    public static final class Builder {
        private final Map<Integer, Long> gender = new HashMap<>();
        private final Map<Integer, Long> genre = new HashMap<>();
        private final Map<Integer, Long> ethnicity = new HashMap<>();
        private final Map<Integer, Long> language = new HashMap<>();
        private final Map<String, Long> country = new HashMap<>();

        public void add(Integer genderId, Integer genreId, Integer ethnicityId, Integer languageId, String countryName, long count) {
            gender.merge(genderId, count, Long::sum);
            genre.merge(genreId, count, Long::sum);
            ethnicity.merge(ethnicityId, count, Long::sum);
            language.merge(languageId, count, Long::sum);
            country.merge(countryName == null || countryName.isBlank() ? null : countryName.trim(), count, Long::sum);
        }

        public CatalogBreakdownCounts build() {
            return new CatalogBreakdownCounts(gender, genre, ethnicity, language, country);
        }
    }
}
