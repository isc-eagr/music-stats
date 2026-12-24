package library.service;

import library.service.CatalogDetailService.Dimension;
import library.service.CatalogDetailService.MixLevels;

import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/**
 * One measure the Library page and the catalog lists can be narrowed by: the catalogs ({@link Dimension}) plus gender,
 * release year (song date, else its album's) and listen year (play dates). {@code param} is its URL param, {@code path}
 * its list page, {@code songExpr} the SQL that resolves a song to it (null for listen years, which pick plays) and
 * {@code dimension} the catalog behind it, or null.
 */
public record CatalogMeasure(String param, String label, String plural, String path, String songExpr, Dimension dimension) {

    public static final CatalogMeasure GENDER = new CatalogMeasure("gender", "Gender", "Genders", "genders",
            "COALESCE(s.override_gender_id, ar.gender_id)", null);
    public static final CatalogMeasure RELEASE_YEAR = new CatalogMeasure("releaseYear", "Release year", "Release years", "release-years",
            CatalogFilters.RELEASE_EXPR, null);
    public static final CatalogMeasure LISTEN_YEAR = new CatalogMeasure("listenYear", "Listen year", "Listen years", "listen-years", null, null);

    /** Every measure, alphabetical like all filters. */
    public static final List<CatalogMeasure> ALL = Stream.concat(Arrays.stream(Dimension.values()).map(CatalogMeasure::new),
            Stream.of(GENDER, RELEASE_YEAR, LISTEN_YEAR)).sorted(Comparator.comparing(CatalogMeasure::label)).toList();

    private CatalogMeasure(Dimension d) {
        this(d.param, d.label, d.plural, d.path, d.songExpr, d);
    }

    public static CatalogMeasure of(Dimension d) {
        return ALL.stream().filter(m -> m.dimension == d).findFirst().orElseThrow();
    }

    /** Countries are keyed by name, everything else by a number. */
    boolean byName() {
        return dimension != null && dimension.byName();
    }

    public boolean isYear() {
        return this == RELEASE_YEAR || this == LISTEN_YEAR;
    }

    /** The Library page with only this value picked. */
    String href(String key) {
        return CatalogDetailService.PAGE + "?" + param + "=" + CatalogFilters.enc(key);
    }

    /** An artist's own value, as the Artists list filters it; null for years, which artists don't have. */
    String artistValue(MixLevels levels, int id) {
        return dimension != null ? levels.artistValue(id, dimension) : this == GENDER ? levels.artistGender(id) : null;
    }

    /** An album's value (album override first), as the Albums list filters it. */
    String albumValue(MixLevels levels, int id) {
        return dimension != null ? levels.albumValue(id, dimension) : this == GENDER ? levels.albumGender(id)
                : this == RELEASE_YEAR ? levels.albumReleased(id) : null;
    }
}
