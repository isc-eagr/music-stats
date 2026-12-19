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
import java.util.stream.Collectors;

/**
 * Filters that narrow the secondary catalog pages (the detail page and the Genres / Subgenres / Languages / Ethnicities /
 * Countries lists) to a slice: values of the catalogs (several values of one = any of them, different ones = all of them),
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

    /** One active filter value; {@code removeHref} is the page without it. {@code tone} is m / f for genders, else null. */
    public record FilterChip(String group, String label, String tone, String removeHref) {}
    public record FilterOption(String value, String label) {}
    /** The values still addable for one filter, alphabetical (years in order). */
    public record FilterGroup(String param, String label, List<FilterOption> options) {}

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
            // Every year from the first play to the last (min / max use the play_date index instead of a full scan)
            List<String> listened = new ArrayList<>();
            jdbc.query("SELECT CAST(strftime('%Y', MIN(play_date)) AS INTEGER) AS f, CAST(strftime('%Y', MAX(play_date)) AS INTEGER) AS l FROM Play",
                    (RowCallbackHandler) rs -> {
                        int first = rs.getInt("f");
                        if (rs.wasNull()) return;
                        for (int y = first; y <= rs.getInt("l"); y++) listened.add(String.valueOf(y));
                    });
            return new Lookups(names, genders, countries, released.stream().filter(java.util.Objects::nonNull).toList(), listened);
        }

        String label(Dimension d, String key) {
            if (key == null) return "Not set";
            if (d.byName()) return key;
            return names.get(d).getOrDefault(key, "Unknown");
        }
    }

    public boolean isEmpty() {
        return values.isEmpty() && genders.isEmpty() && releaseYears.isEmpty() && listenYears.isEmpty();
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
     * The lists take one date range, so several release or listen years become the range from the first to the last.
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
        if (!releaseYears.isEmpty()) {
            parts.add("releaseDateMode=between&releaseDateFrom=" + releaseYears.get(0) + "-01-01&releaseDateTo="
                    + releaseYears.get(releaseYears.size() - 1) + "-12-31");
        }
        if (!listenYears.isEmpty()) {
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

    // ── Labels, chips and pickers ──

    /** One label per filter ("Rap / Trap", "Male", "released 2015", "listened 2020 / 2021"). */
    public List<String> labels(Lookups l) {
        List<String> out = new ArrayList<>();
        values.forEach((d, vals) -> out.add(vals.stream().map(v -> l.label(d, v)).collect(Collectors.joining(" / "))));
        if (!genders.isEmpty()) out.add(genders.stream().map(l.genders()::get).collect(Collectors.joining(" / ")));
        if (!releaseYears.isEmpty()) out.add("released " + String.join(" / ", releaseYears));
        if (!listenYears.isEmpty()) out.add("listened " + String.join(" / ", listenYears));
        return out;
    }

    /** A chip per value, each linking to {@code base} with every other filter kept. */
    public List<FilterChip> chips(String base, Lookups l) {
        List<FilterChip> out = new ArrayList<>();
        values.forEach((d, vals) -> {
            for (String v : vals) {
                Map<Dimension, List<String>> rest = new EnumMap<>(values);
                List<String> left = without(vals, v);
                if (left.isEmpty()) rest.remove(d); else rest.put(d, left);
                out.add(new FilterChip(d.label, l.label(d, v), null,
                        new CatalogFilters(rest, genders, releaseYears, listenYears).href(base)));
            }
        });
        for (String g : genders) {
            int b = CatalogDetailService.bucket(l.genders().get(g));
            out.add(new FilterChip("Gender", l.genders().get(g), b == 0 ? "m" : b == 1 ? "f" : null,
                    new CatalogFilters(values, without(genders, g), releaseYears, listenYears).href(base)));
        }
        for (String y : releaseYears) {
            out.add(new FilterChip("Released", y, null, new CatalogFilters(values, genders, without(releaseYears, y), listenYears).href(base)));
        }
        for (String y : listenYears) {
            out.add(new FilterChip("Listened", y, null, new CatalogFilters(values, genders, releaseYears, without(listenYears, y)).href(base)));
        }
        return out;
    }

    /** Every catalog but {@code page} (null = all of them), then Gender, Release year and Listen year, without picked values. */
    public List<FilterGroup> groups(Dimension page, Lookups l) {
        List<FilterGroup> out = new ArrayList<>();
        for (Dimension d : Dimension.values()) {
            if (d == page) continue;
            List<String> picked = values.getOrDefault(d, List.of());
            List<FilterOption> options = (d.byName() ? l.countries().stream().map(c -> new FilterOption(c, c))
                    : l.names().get(d).entrySet().stream().map(e -> new FilterOption(e.getKey(), e.getValue())))
                    .filter(o -> !picked.contains(o.value()) && o.label() != null)
                    .sorted(Comparator.comparing(FilterOption::label, String.CASE_INSENSITIVE_ORDER)).toList();
            out.add(new FilterGroup(d.param, d.label, options));
        }
        out.add(new FilterGroup("gender", "Gender", l.genders().entrySet().stream()
                .filter(e -> !genders.contains(e.getKey()) && e.getValue() != null)
                .map(e -> new FilterOption(e.getKey(), e.getValue()))
                .sorted(Comparator.comparing(FilterOption::label, String.CASE_INSENSITIVE_ORDER)).toList()));
        out.add(new FilterGroup("releaseYear", "Release year", years(l.releaseYears(), releaseYears)));
        out.add(new FilterGroup("listenYear", "Listen year", years(l.listenYears(), listenYears)));
        return out;
    }

    private static List<FilterOption> years(List<String> all, List<String> picked) {
        return all.stream().filter(y -> !picked.contains(y)).map(y -> new FilterOption(y, y)).toList();
    }

    // ── Helpers ──

    private static List<String> without(List<String> list, String value) {
        return list.stream().filter(x -> !x.equals(value)).toList();
    }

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
