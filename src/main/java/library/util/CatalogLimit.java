package library.util;

import library.dto.CatalogBreakdownCounts;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

/**
 * "First N items" limit of the Artists, Albums and Songs lists (the {@code top} request param): after filters and
 * sort, only the first N rows are listed, counted and used for the Gender / Genre / Ethnicity / Language / Country tiles.
 */
public final class CatalogLimit {

    public static final int MAX = 10_000;

    private CatalogLimit() {
    }

    /** One page of a catalog list, as the list services return it. */
    @FunctionalInterface
    public interface PageFetcher<T> {
        List<T> fetch(int page, int perPage, boolean includeExtendedStats);
    }

    /** Null (no limit) for a missing or non-positive value, otherwise capped at {@link #MAX}. */
    public static Integer normalize(Integer top) {
        return top == null || top <= 0 ? null : Math.min(top, MAX);
    }

    public static long capTotal(long total, Integer top) {
        return top == null ? total : Math.min(total, top);
    }

    /** True when the limit drops rows from the filtered list, so the tiles must be counted from the first N rows. */
    public static boolean cuts(Integer top, long total) {
        return top != null && top < total;
    }

    /** Drops the rows of a page that fall past the limit. */
    public static <T> List<T> trimPage(List<T> items, int page, int perPage, Integer top) {
        if (top == null) {
            return items;
        }
        long remaining = (long) top - (long) page * perPage;
        if (remaining >= items.size()) {
            return items;
        }
        return new ArrayList<>(items.subList(0, (int) Math.max(0, remaining)));
    }

    /** Tile counts of already loaded rows, using each row's effective (override-resolved) values. */
    public static <T> CatalogBreakdownCounts countBreakdowns(List<T> items, Function<T, Integer> gender,
                                                             Function<T, Integer> genre, Function<T, Integer> ethnicity,
                                                             Function<T, Integer> language, Function<T, String> country) {
        CatalogBreakdownCounts.Builder builder = new CatalogBreakdownCounts.Builder();
        for (T item : items) {
            builder.add(gender.apply(item), genre.apply(item), ethnicity.apply(item), language.apply(item), country.apply(item), 1);
        }
        return builder.build();
    }
}
