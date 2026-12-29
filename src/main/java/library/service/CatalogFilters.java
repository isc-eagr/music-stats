package library.service;

import library.service.CatalogDetailService.Dimension;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * What is picked in the selector bar of the Library page and of the Genres / Subgenres / Languages / Ethnicities /
 * Countries lists, narrowing them to a slice: values of the catalogs (several values of one = any of them, different ones = all of them),
 * genders (Gender ids, song override first), release years (song date, else its album's) and listen years (play dates).
 *
 * Catalogs, genders and release years pick songs ({@link #songSql()} over Song s, Artist ar, Album al); listen years pick
 * plays ({@link #playSql()} over Play p).
 */
public record CatalogFilters(Map<Dimension, List<String>> values, List<String> genders, List<String> releaseYears,
                             List<String> listenYears) {

    public static final CatalogFilters NONE = new CatalogFilters(Map.of(), List.of(), List.of(), List.of());
    public static final String RELEASE_EXPR = "CAST(strftime('%Y', COALESCE(s.release_date, al.release_date)) AS INTEGER)";
    public static final String LISTEN_EXPR = "CAST(strftime('%Y', p.play_date) AS INTEGER)";

    /** {@code tone} is m / f for genders, else null. */
    public record Option(String value, String label, String tone, boolean checked) {}

    /** One selector of the bar: every value of a measure (alphabetical, years newest first) with the picked ones checked. */
    public record Selector(String param, String label, boolean years, List<Option> options) {
        private static final int SEARCH_FROM = 13;

        public List<Option> picked() {
            return options.stream().filter(Option::checked).toList();
        }

        /** m / f when only that gender is picked. */
        public String tone() {
            List<Option> picked = picked();
            return picked.size() == 1 ? picked.get(0).tone() : null;
        }

        public boolean searchable() {
            return !years && options.size() >= SEARCH_FROM;
        }
    }

    /** One picked value and the measure it belongs to. */
    public record Pick(CatalogMeasure measure, String value) {}

    /** Names behind the filter values: lookup ids per catalog, countries, genders and the years that have data. */
    public record Lookups(Map<Dimension, Map<String, String>> names, Map<String, String> genders, List<String> countries,
                          List<String> releaseYears, List<String> listenYears) {

        public static Lookups load(JdbcTemplate jdbc) {
            Map<Dimension, Map<String, String>> names = new EnumMap<>(Dimension.class);
            for (Dimension d : Dimension.values()) {
                if (d.byName()) continue;
                Map<String, String> m = new HashMap<>();
                jdbc.query("SELECT id, name FROM " + d.table, (RowCallbackHandler) rs -> m.put(rs.getString("id"), rs.getString("name")));
                names.put(d, m);
            }
            Map<String, String> genders = new LinkedHashMap<>();
            jdbc.query("SELECT id, name FROM Gender ORDER BY id", (RowCallbackHandler) rs -> genders.put(rs.getString("id"), rs.getString("name")));
            List<String> countries = jdbc.queryForList("SELECT DISTINCT country FROM Artist WHERE country IS NOT NULL AND TRIM(country) <> ''",
                    String.class);
            List<String> released = jdbc.queryForList("SELECT DISTINCT " + RELEASE_EXPR + " AS y FROM Song s LEFT JOIN Album al ON al.id = s.album_id"
                    + " WHERE COALESCE(s.release_date, al.release_date) IS NOT NULL ORDER BY y", String.class);
            List<String> listened = listenYears(jdbc).stream().map(String::valueOf).toList();
            return new Lookups(names, genders, countries, released.stream().filter(java.util.Objects::nonNull).toList(), listened);
        }

        /** Every year from the first play to the last. Each end is its own subquery, so both come straight from the index. */
        static List<Integer> listenYears(JdbcTemplate jdbc) {
            return jdbc.query("""
                    SELECT CAST(strftime('%Y', (SELECT MIN(play_date) FROM Play)) AS INTEGER) AS f,
                           CAST(strftime('%Y', (SELECT MAX(play_date) FROM Play)) AS INTEGER) AS l
                    """, rs -> {
                rs.next();
                int first = rs.getInt("f");
                return rs.wasNull() ? List.of() : IntStream.rangeClosed(first, rs.getInt("l")).boxed().toList();
            });
        }

        String label(CatalogMeasure m, String key) {
            if (key == null) return "Not set";
            if (m.isYear() || m.byName()) return key;
            return (m.dimension() == null ? genders : names.get(m.dimension())).getOrDefault(key, "Unknown");
        }

        /** Every value of a measure that can be picked. */
        private List<String> values(CatalogMeasure m) {
            if (m == CatalogMeasure.RELEASE_YEAR) return releaseYears;
            if (m == CatalogMeasure.LISTEN_YEAR) return listenYears;
            return m.byName() ? countries : List.copyOf((m.dimension() == null ? genders : names.get(m.dimension())).keySet());
        }
    }

    public boolean isEmpty() {
        return values.isEmpty() && genders.isEmpty() && releaseYears.isEmpty() && listenYears.isEmpty();
    }

    /** The picked values of one measure. */
    public List<String> picked(CatalogMeasure m) {
        if (m == CatalogMeasure.GENDER) return genders;
        if (m == CatalogMeasure.RELEASE_YEAR) return releaseYears;
        if (m == CatalogMeasure.LISTEN_YEAR) return listenYears;
        return values.getOrDefault(m.dimension(), List.of());
    }

    /** These filters with {@code m} set to only {@code value}. */
    public CatalogFilters with(CatalogMeasure m, String value) {
        List<String> one = List.of(value);
        if (m == CatalogMeasure.GENDER) return new CatalogFilters(values, one, releaseYears, listenYears);
        if (m == CatalogMeasure.RELEASE_YEAR) return new CatalogFilters(values, genders, one, listenYears);
        if (m == CatalogMeasure.LISTEN_YEAR) return new CatalogFilters(values, genders, releaseYears, one);
        Map<Dimension, List<String>> v = new EnumMap<>(Dimension.class);
        v.putAll(values);
        v.put(m.dimension(), one);
        return new CatalogFilters(v, genders, releaseYears, listenYears);
    }

    /** Only {@code m}'s picks. */
    public CatalogFilters only(CatalogMeasure m) {
        List<String> none = List.of();
        return new CatalogFilters(m.dimension() == null ? Map.of() : Map.of(m.dimension(), picked(m)), m == CatalogMeasure.GENDER ? genders : none,
                m == CatalogMeasure.RELEASE_YEAR ? releaseYears : none, m == CatalogMeasure.LISTEN_YEAR ? listenYears : none);
    }

    /** The measures with something picked. */
    public List<CatalogMeasure> measures() {
        return CatalogMeasure.ALL.stream().filter(m -> !picked(m).isEmpty()).toList();
    }

    /** The picked value when there is exactly one on the whole page. */
    public Optional<Pick> single() {
        List<CatalogMeasure> on = measures();
        return on.size() == 1 && picked(on.get(0)).size() == 1 ? Optional.of(new Pick(on.get(0), picked(on.get(0)).get(0))) : Optional.empty();
    }

    /** False when the picked release or listen years skip a year: the lists take one range, so they can't show the slice. */
    public boolean linkable() {
        return noGaps(releaseYears) && noGaps(listenYears);
    }

    private static boolean noGaps(List<String> years) {
        return years.isEmpty() || Integer.parseInt(years.get(years.size() - 1)) - Integer.parseInt(years.get(0)) == years.size() - 1;
    }

    public boolean hasListenYears() {
        return !listenYears.isEmpty();
    }

    /**
     * From request params (genre, subgenre, language, ethnicity, country, gender, releaseYear, listenYear), leaving out
     * {@code page} (the catalog a page is about, or null), blanks, duplicates and ids or years that are not numbers.
     */
    public static CatalogFilters from(Dimension page, Map<String, List<String>> params) {
        Map<Dimension, List<String>> values = new EnumMap<>(Dimension.class);
        for (Dimension d : Dimension.values()) {
            if (d == page) continue;
            List<String> v = clean(params.get(d.param), !d.byName());
            if (!v.isEmpty()) values.put(d, v);
        }
        return new CatalogFilters(values, clean(params.get("gender"), true), sorted(clean(params.get("releaseYear"), true)),
                sorted(clean(params.get("listenYear"), true)));
    }

    /** Drops values that name nothing (unknown ids, countries no artist has, years without data). */
    public CatalogFilters known(Lookups l) {
        Map<Dimension, List<String>> ok = new EnumMap<>(Dimension.class);
        values.forEach((d, vals) -> {
            List<String> kept = vals.stream().filter(v -> d.byName() ? l.countries().contains(v) : l.names().get(d).containsKey(v)).toList();
            if (!kept.isEmpty()) ok.put(d, kept);
        });
        return new CatalogFilters(ok, genders.stream().filter(l.genders()::containsKey).toList(),
                releaseYears.stream().filter(l.releaseYears()::contains).toList(), listenYears.stream().filter(l.listenYears()::contains).toList());
    }

    // ── SQL ──

    /** " AND expr IN (?, ...)" per catalog, gender and release year, over Song s, Artist ar and Album al. */
    public String songSql() {
        StringBuilder sb = new StringBuilder();
        values.forEach((d, vals) -> sb.append(" AND ").append(d.songExpr).append(" IN (").append(marks(vals.size())).append(")"));
        if (!genders.isEmpty()) sb.append(" AND COALESCE(s.override_gender_id, ar.gender_id) IN (").append(marks(genders.size())).append(")");
        if (!releaseYears.isEmpty()) sb.append(" AND ").append(RELEASE_EXPR).append(" IN (").append(marks(releaseYears.size())).append(")");
        return sb.toString();
    }

    public Object[] songParams() {
        List<Object> out = new ArrayList<>();
        values.forEach((d, vals) -> vals.forEach(v -> out.add(d.byName() ? v : (Object) Integer.parseInt(v))));
        genders.forEach(g -> out.add(Integer.parseInt(g)));
        releaseYears.forEach(y -> out.add(Integer.parseInt(y)));
        return out.toArray();
    }

    /** " AND year(p.play_date) IN (?, ...)" for the listen years, over Play p; empty without them. */
    public String playSql() {
        return listenYears.isEmpty() ? "" : " AND " + LISTEN_EXPR + " IN (" + marks(listenYears.size()) + ")";
    }

    public Object[] playParams() {
        return listenYears.stream().map(Integer::parseInt).toArray();
    }

    /** {@link #songSql()} then {@link #playSql()}, for queries that join Play with Song, Artist and Album. */
    public String sql() {
        return songSql() + playSql();
    }

    public Object[] params() {
        return concat(songParams(), playParams());
    }

    public static Object[] concat(Object[]... parts) {
        List<Object> out = new ArrayList<>();
        for (Object[] p : parts) Collections.addAll(out, p);
        return out.toArray();
    }

    private static String marks(int n) {
        return String.join(", ", Collections.nCopies(n, "?"));
    }

    // ── Links ──

    /**
     * Artists / Albums / Songs list params for these filters, leaving out {@code skip} (a param the link sets itself).
     * The lists take one date range, so release and listen years become the range from the first to the last; only right
     * when they are {@link #linkable()}.
     */
    public String listQuery(String skip) {
        List<String> parts = new ArrayList<>();
        values.forEach((d, vals) -> {
            if (d.param.equals(skip)) return;
            vals.forEach(v -> parts.add(d.param + "=" + enc(v)));
            parts.add(d.param + "Mode=includes");
        });
        if (!"gender".equals(skip) && !genders.isEmpty()) {
            genders.forEach(g -> parts.add("gender=" + g));
            parts.add("genderMode=includes");
        }
        if (!"releaseYear".equals(skip) && !releaseYears.isEmpty()) {
            parts.add("releaseDateMode=between&releaseDateFrom=" + releaseYears.get(0) + "-01-01&releaseDateTo="
                    + releaseYears.get(releaseYears.size() - 1) + "-12-31");
        }
        if (!"listenYear".equals(skip) && !listenYears.isEmpty()) {
            parts.add("listenedDateFrom=" + listenYears.get(0) + "-01-01&listenedDateTo=" + listenYears.get(listenYears.size() - 1) + "-12-31");
        }
        return String.join("&", parts);
    }

    /** "&" + {@link #listQuery}, or empty without filters. */
    public String listSuffix(String skip) {
        String q = listQuery(skip);
        return q.isEmpty() ? "" : "&" + q;
    }

    /** This page's own URL params for these filters (values only), "" without any. */
    public String pageQuery() {
        return pageParams().stream().map(p -> p.name() + "=" + enc(p.value())).collect(Collectors.joining("&"));
    }

    /** One URL param of these filters, e.g. for the hidden inputs that keep them on a list page's search form. */
    public record Param(String name, String value) {}

    /** This page's own URL params for these filters, unencoded. */
    public List<Param> pageParams() {
        List<Param> out = new ArrayList<>();
        values.forEach((d, vals) -> vals.forEach(v -> out.add(new Param(d.param, v))));
        genders.forEach(g -> out.add(new Param("gender", g)));
        releaseYears.forEach(y -> out.add(new Param("releaseYear", y)));
        listenYears.forEach(y -> out.add(new Param("listenYear", y)));
        return out;
    }

    /** {@code base} plus these filters' params; {@code base} may already carry a query. */
    public String href(String base) {
        String q = pageQuery();
        return q.isEmpty() ? base : base + (base.contains("?") ? "&" : "?") + q;
    }

    // ── Labels and selectors ──

    /** One label per filter ("Rap / Trap", "Male", "released 2015", "listened 2020 / 2021"), the first few values of long ones. */
    public List<String> labels(Lookups l) {
        List<String> out = new ArrayList<>();
        values.keySet().forEach(d -> out.add(label(CatalogMeasure.of(d), l)));
        if (!genders.isEmpty()) out.add(label(CatalogMeasure.GENDER, l));
        if (!releaseYears.isEmpty()) out.add("released " + label(CatalogMeasure.RELEASE_YEAR, l));
        if (!listenYears.isEmpty()) out.add("listened " + label(CatalogMeasure.LISTEN_YEAR, l));
        return out;
    }

    /** The picked values of one measure: "Rap / Trap", or "Rap / Trap / Pop + 2 more" past the third. */
    public String label(CatalogMeasure m, Lookups l) {
        List<String> picked = picked(m);
        return picked.stream().limit(3).map(v -> l.label(m, v)).collect(Collectors.joining(" / "))
                + (picked.size() > 3 ? " + " + (picked.size() - 3) + " more" : "");
    }

    /** A selector per measure but {@code page}'s own (null = all of them), leaving out measures without values. */
    public List<Selector> selectors(Dimension page, Lookups l) {
        List<Selector> out = new ArrayList<>();
        for (CatalogMeasure m : CatalogMeasure.ALL) {
            if (page != null && m.dimension() == page) continue;
            List<String> picked = picked(m);
            List<Option> options = l.values(m).stream().filter(v -> l.label(m, v) != null)
                    .map(v -> new Option(v, l.label(m, v), m == CatalogMeasure.GENDER ? tone(l.label(m, v)) : null, picked.contains(v)))
                    .sorted(m.isYear() ? Comparator.comparingInt((Option o) -> -Integer.parseInt(o.value()))
                            : Comparator.comparing(Option::label, String.CASE_INSENSITIVE_ORDER)).toList();
            if (!options.isEmpty()) out.add(new Selector(m.param(), m.label(), m.isYear(), options));
        }
        return out;
    }

    private static String tone(String gender) {
        int b = CatalogDetailService.bucket(gender);
        return b == 0 ? "m" : b == 1 ? "f" : null;
    }

    // ── Helpers ──

    private static List<String> sorted(List<String> years) {
        return years.stream().sorted(Comparator.comparingInt(Integer::parseInt)).toList();
    }

    private static List<String> clean(List<String> raw, boolean numeric) {
        if (raw == null) return List.of();
        List<String> out = new ArrayList<>();
        for (String r : raw) {
            if (r == null || r.isBlank()) continue;
            String v = r.trim();
            if (numeric) {
                try {
                    v = String.valueOf(Integer.parseInt(v));
                } catch (NumberFormatException e) {
                    continue;
                }
            }
            if (!out.contains(v)) out.add(v);
        }
        return out;
    }

    static String enc(String v) {
        return URLEncoder.encode(v, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
