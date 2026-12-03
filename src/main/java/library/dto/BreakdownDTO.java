package library.dto;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;

/**
 * One breakdown tile (Gender, Genre, Ethnicity, Language or Country) as drawn by the shared
 * {@code fragments/breakdowns} fragment: every value with its item count and share, biggest first,
 * with items missing the value last as "Unknown". Used by the chart pages and the catalog lists.
 * The tile lists at most {@link #MAX_SHOWN} entries ({@link #shown()}); its tooltip keeps every value.
 */
public record BreakdownDTO(String key, String label, int total, List<Slice> slices) {

    public static final String UNKNOWN = "Unknown";

    /** Most entries a tile lists (Other and Unknown included), about three lines on a desktop tile. */
    public static final int MAX_SHOWN = 7;

    /** One value of the tile; {@code other} marks the "Other (n)" entry that sums the smallest values. */
    public record Slice(String name, int count, int percent, boolean other) {
        public Slice(String name, int count, int percent) {
            this(name, count, percent, false);
        }
    }

    /** Genre, Ethnicity, Language and Country breakdowns of a chart's entries, in that order. */
    public static List<BreakdownDTO> forEntries(List<ChartEntryDTO> entries) {
        return List.of(
            of("genre", "Genre", entries, ChartEntryDTO::getGenreName),
            of("ethnicity", "Ethnicity", entries, ChartEntryDTO::getEthnicityName),
            of("language", "Language", entries, ChartEntryDTO::getLanguageName),
            of("country", "Country", entries, ChartEntryDTO::getCountryName));
    }

    /** Gender, Genre, Ethnicity, Language and Country breakdowns of a filtered catalog list, ids resolved to names. */
    public static List<BreakdownDTO> forCatalog(CatalogBreakdownCounts counts, Map<Integer, String> genders,
                                                Map<Integer, String> genres, Map<Integer, String> ethnicities,
                                                Map<Integer, String> languages) {
        return List.of(
            ofCounts("gender", "Gender", counts.gender(), genders::get),
            ofCounts("genre", "Genre", counts.genre(), genres::get),
            ofCounts("ethnicity", "Ethnicity", counts.ethnicity(), ethnicities::get),
            ofCounts("language", "Language", counts.language(), languages::get),
            ofCounts("country", "Country", counts.country(), Function.identity()));
    }

    static BreakdownDTO of(String key, String label, List<ChartEntryDTO> entries, Function<ChartEntryDTO, String> value) {
        Map<String, Integer> counts = new LinkedHashMap<>();
        for (ChartEntryDTO entry : entries == null ? List.<ChartEntryDTO>of() : entries) {
            counts.merge(nameOrUnknown(value.apply(entry)), 1, Integer::sum);
        }
        return fromNames(key, label, counts);
    }

    /** Counts keyed by id (or name); a null key or a key without a name counts as Unknown. */
    static <K> BreakdownDTO ofCounts(String key, String label, Map<K, Long> counts, Function<K, String> name) {
        Map<String, Integer> byName = new LinkedHashMap<>();
        counts.forEach((id, count) -> byName.merge(nameOrUnknown(id == null ? null : name.apply(id)), count.intValue(), Integer::sum));
        return fromNames(key, label, byName);
    }

    private static String nameOrUnknown(String name) {
        return name == null || name.isBlank() ? UNKNOWN : name.trim();
    }

    private static BreakdownDTO fromNames(String key, String label, Map<String, Integer> counts) {
        int total = counts.values().stream().mapToInt(Integer::intValue).sum();
        List<Slice> slices = new ArrayList<>();
        counts.forEach((name, count) -> {
            if (count > 0) {
                slices.add(new Slice(name, count, percent(count, total)));
            }
        });
        slices.sort(Comparator.comparing((Slice slice) -> UNKNOWN.equals(slice.name()))
            .thenComparing(Slice::count, Comparator.reverseOrder())
            .thenComparing(Slice::name));
        return new BreakdownDTO(key, label, total, List.copyOf(slices));
    }

    private static int percent(int count, int total) {
        return total == 0 ? 0 : (int) Math.round(count * 100.0 / total);
    }

    /**
     * The entries the tile draws: every value when they fit in {@link #MAX_SHOWN}, otherwise the biggest ones,
     * the rest summed into "Other (n)", then Unknown. Other always groups at least two values.
     */
    public List<Slice> shown() {
        if (slices.size() <= MAX_SHOWN) {
            return slices;
        }
        boolean hasUnknown = UNKNOWN.equals(slices.getLast().name());
        List<Slice> known = hasUnknown ? slices.subList(0, slices.size() - 1) : slices;
        int keep = MAX_SHOWN - 1 - (hasUnknown ? 1 : 0);
        List<Slice> rest = known.subList(keep, known.size());
        int otherCount = rest.stream().mapToInt(Slice::count).sum();

        List<Slice> shown = new ArrayList<>(known.subList(0, keep));
        shown.add(new Slice("Other (" + rest.size() + ")", otherCount, percent(otherCount, total), true));
        if (hasUnknown) {
            shown.add(slices.getLast());
        }
        return List.copyOf(shown);
    }

    /** The biggest known value, or the first slice when everything is unknown; null when there are no items. */
    public Slice top() {
        return slices.isEmpty() ? null : slices.getFirst();
    }
}
