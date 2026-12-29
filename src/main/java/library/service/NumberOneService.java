package library.service;

import library.dto.ChartOverviewRows.SongRow;
import library.service.ChartOverviewService.Chart;
import library.util.CoverUrls;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.util.LinkedMultiValueMap;

import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.IntUnaryOperator;

/**
 * The Number Ones pages of every chart (Weekly songs and albums, Hot 100, TRL, Vato's Cuntdown): who held #1 in each
 * chart period (week or day) of a year, and the artists and songs ranked by their total time at #1, for that year or
 * all time.
 */
@Service
public class NumberOneService {

    /** Entries further apart than this are not consecutive: a missing week, or a longer break than the daily charts take. */
    private static final int MAX_GAP_DAYS = 13;

    /** What a row shows for one song or album. {@code gender} is "male", "female" or null, {@code itemId} null when unlinked. */
    public record Display(Integer itemId, String title, String artistName, Integer artistId, String gender,
                          String link, String coverUrl) {
    }

    /** One chart period's #1: its ISO date, the item's identity key, the link to that chart and the item's plays in it. */
    private record TopEntry(String date, String key, String href, Integer plays) {
    }

    /** A year in the year strip ({@code year} null = all time) with how its periods split by gender. */
    public record YearTab(String year, String href, int periods, int male, int female) {

        public double malePct() {
            return percent(male, periods);
        }

        public double femalePct() {
            return percent(female, periods);
        }

        /** Periods held by a mixed act or by one whose gender is not in the library. */
        public int other() {
            return periods - male - female;
        }
    }

    /**
     * One period of the picked year. {@code number} counts every different item to reach #1, {@code sequence} differs by
     * one between consecutive periods, and a span of 0 means the cell above covers this row too. {@code artistKey}
     * includes the gender, so an artist cell never covers rows tinted differently.
     */
    public record PeriodRow(String date, String href, int sequence, String key, String artistKey, Display display,
                            Integer plays, int number, boolean firstTime, int total, int allTimeTotal, boolean mostPlayed,
                            int itemSpan, int artistSpan, boolean goldNumber) {

        public String dateDisplay() {
            return displayDate(date);
        }
    }

    /** One artist's time at #1. {@code total} is for the page's year, or all time when no year is picked. */
    public record ArtistTotal(int rank, String name, Integer artistId, String gender, int items, int total,
                              int allTimeTotal, String firstDate, String lastDate, double barPct) {

        public String firstDisplay() {
            return displayDate(firstDate);
        }

        public String lastDisplay() {
            return displayDate(lastDate);
        }
    }

    /** One song's or album's time at #1; {@code plays} (all time) is filled in on the all-time page only. */
    public record ItemTotal(int rank, Display display, int total, int allTimeTotal, Integer plays,
                            String firstDate, String lastDate, double barPct) {

        public String firstDisplay() {
            return displayDate(firstDate);
        }

        public String lastDisplay() {
            return displayDate(lastDate);
        }
    }

    /** {@code year} is null on the all-time page, which has no {@code rows}. */
    public record Page(String year, YearTab current, YearTab previous, YearTab next, List<YearTab> years,
                       List<PeriodRow> rows, List<ArtistTotal> artists, List<ItemTotal> items) {

        public long maleArtists() {
            return artists.stream().filter(artist -> MALE.equals(artist.gender())).count();
        }

        public long maleItems() {
            return items.stream().filter(item -> MALE.equals(item.display().gender())).count();
        }
    }

    /** A chart entry placed in the chart's whole history. */
    private record Period(TopEntry entry, Display display, String artistKey, int sequence, int number, boolean firstTime) {

        String year() {
            return entry.date().substring(0, 4);
        }

        String itemKey() {
            return entry.key();
        }

        String artistCell() {
            return artistKey + "|" + display.gender();
        }

        boolean follows(Period other) {
            return Math.abs(sequence - other.sequence) == 1;
        }
    }

    /** Time at #1 added up for one artist, song or album. */
    private static final class Tally {
        private final Period sample;
        private final Set<String> items = new HashSet<>();
        private int total;
        private String firstDate;
        private String lastDate;

        private Tally(Period sample) {
            this.sample = sample;
        }

        private void add(Period period) {
            total++;
            items.add(period.itemKey());
            if (firstDate == null) firstDate = period.entry().date();
            lastDate = period.entry().date();
        }
    }

    private static final String MALE = "male";
    private static final String FEMALE = "female";
    private static final Display UNKNOWN = new Display(null, "Unknown", "Unknown", null, null, null, null);

    private final JdbcTemplate jdbcTemplate;
    private final ChartOverviewService chartOverviewService;
    private final SongService songService;

    public NumberOneService(JdbcTemplate jdbcTemplate, ChartOverviewService chartOverviewService, SongService songService) {
        this.jdbcTemplate = jdbcTemplate;
        this.chartOverviewService = chartOverviewService;
        this.songService = songService;
    }

    /** The page's address; {@code year} null = all time. Albums exist on the weekly chart only. */
    public static String pageHref(Chart chart, String type, String year) {
        List<String> params = new ArrayList<>();
        if (isAlbum(chart, type)) params.add("type=album");
        if (year != null) params.add("year=" + year);
        return "/charts/" + chart.key() + "/number-ones" + (params.isEmpty() ? "" : "?" + String.join("&", params));
    }

    private static boolean isAlbum(Chart chart, String type) {
        return chart == Chart.WEEKLY && "album".equals(type);
    }

    /** The page for one year, or for all time when the chart has no #1 in {@code requestedYear}. */
    public Page page(Chart chart, String type, String requestedYear) {
        boolean album = isAlbum(chart, type);
        Map<String, Display> displays = new HashMap<>();
        List<Period> periods = periods(entries(chart, album, displays), displays);
        TreeMap<String, List<Period>> byYear = new TreeMap<>();
        periods.forEach(period -> byYear.computeIfAbsent(period.year(), year -> new ArrayList<>()).add(period));
        String year = requestedYear != null && byYear.containsKey(requestedYear) ? requestedYear : null;

        List<YearTab> years = new ArrayList<>();
        years.add(yearTab(chart, type, null, periods));
        byYear.descendingMap().forEach((key, list) -> years.add(yearTab(chart, type, key, list)));

        List<Period> shown = year == null ? periods : byYear.get(year);
        Map<String, Tally> allItems = tally(periods, Period::itemKey);
        Map<String, Tally> allArtists = tally(periods, Period::artistKey);
        Map<String, Tally> items = year == null ? allItems : tally(shown, Period::itemKey);
        Map<String, Tally> artists = year == null ? allArtists : tally(shown, Period::artistKey);

        IntUnaryOperator entryId = album ? id -> id : songService.songVersions()::entryOf;
        List<ArtistTotal> artistTotals = artistTotals(artists, allArtists);
        if (year == null) {
            return new Page(null, years.getFirst(), null, null, years, List.of(), artistTotals,
                    itemTotals(items, allItems, playCounts(album, null, entryId), entryId));
        }
        Integer mostPlayed = chart == Chart.WEEKLY ? mostPlayed(playCounts(album, year, entryId)) : null;
        return new Page(year, tab(years, year), tab(years, byYear.lowerKey(year)), tab(years, byYear.higherKey(year)), years,
                rows(shown, items, allItems, mostPlayed, entryId), artistTotals, itemTotals(items, allItems, Map.of(), entryId));
    }

    private static YearTab yearTab(Chart chart, String type, String year, List<Period> periods) {
        return new YearTab(year, pageHref(chart, type, year), periods.size(), count(periods, MALE), count(periods, FEMALE));
    }

    private static YearTab tab(List<YearTab> tabs, String year) {
        return year == null ? null : tabs.stream().filter(tab -> year.equals(tab.year())).findFirst().orElse(null);
    }

    private static int count(List<Period> periods, String gender) {
        return (int) periods.stream().filter(period -> gender.equals(period.display().gender())).count();
    }

    /** Chronological entries placed in the chart's history; a second #1 on the same date is ignored. */
    private static List<Period> periods(List<TopEntry> entries, Map<String, Display> displays) {
        List<Period> periods = new ArrayList<>();
        Map<String, Integer> numbers = new HashMap<>();
        String lastDate = null;
        int sequence = 0;
        for (TopEntry entry : entries) {
            if (entry.key() == null || entry.date() == null || entry.date().equals(lastDate)) continue;
            boolean gap = lastDate != null
                    && ChronoUnit.DAYS.between(LocalDate.parse(lastDate), LocalDate.parse(entry.date())) > MAX_GAP_DAYS;
            sequence += gap ? 2 : 1;
            lastDate = entry.date();
            boolean firstTime = !numbers.containsKey(entry.key());
            int number = numbers.computeIfAbsent(entry.key(), key -> numbers.size() + 1);
            Display display = displays.getOrDefault(entry.key(), UNKNOWN);
            String artistKey = display.artistId() != null ? "a:" + display.artistId() : "n:" + normalize(display.artistName());
            periods.add(new Period(entry, display, artistKey, sequence, number, firstTime));
        }
        return periods;
    }

    private static Map<String, Tally> tally(List<Period> periods, Function<Period, String> key) {
        Map<String, Tally> tallies = new HashMap<>();
        periods.forEach(period -> tallies.computeIfAbsent(key.apply(period), k -> new Tally(period)).add(period));
        return tallies;
    }

    /** The year's periods, newest first, with the same item or artist in consecutive periods sharing one cell. */
    private static List<PeriodRow> rows(List<Period> periods, Map<String, Tally> items, Map<String, Tally> allItems,
                                        Integer mostPlayed, IntUnaryOperator entryId) {
        List<Period> newestFirst = periods.reversed();
        List<PeriodRow> rows = new ArrayList<>(newestFirst.size());
        for (int i = 0; i < newestFirst.size(); i++) {
            Period period = newestFirst.get(i);
            String key = period.itemKey();
            Integer itemId = period.display().itemId();
            int itemSpan = span(newestFirst, i, Period::itemKey);
            boolean gold = newestFirst.subList(i, i + itemSpan).stream().anyMatch(Period::firstTime);
            rows.add(new PeriodRow(period.entry().date(), period.entry().href(), period.sequence(), key, period.artistCell(),
                    period.display(), period.entry().plays(), period.number(), period.firstTime(), items.get(key).total,
                    allItems.get(key).total, mostPlayed != null && itemId != null && entryId.applyAsInt(itemId) == mostPlayed,
                    itemSpan, span(newestFirst, i, Period::artistCell), gold));
        }
        return rows;
    }

    /** How many rows the cell starting at {@code index} covers; 0 when the cell above already covers this row. */
    private static int span(List<Period> periods, int index, Function<Period, String> key) {
        if (index > 0 && joined(periods.get(index - 1), periods.get(index), key)) return 0;
        int span = 1;
        while (index + span < periods.size() && joined(periods.get(index + span - 1), periods.get(index + span), key)) span++;
        return span;
    }

    private static boolean joined(Period a, Period b, Function<Period, String> key) {
        return a.follows(b) && key.apply(a).equals(key.apply(b));
    }

    private List<ArtistTotal> artistTotals(Map<String, Tally> artists, Map<String, Tally> allArtists) {
        Map<Integer, String> genders = artistGenders();
        List<Map.Entry<String, Tally>> ranked = artists.entrySet().stream()
                .sorted(Comparator.comparingInt((Map.Entry<String, Tally> e) -> -e.getValue().total)
                        .thenComparingInt(e -> -e.getValue().items.size())
                        .thenComparingInt(e -> -allArtists.get(e.getKey()).total)
                        .thenComparing(e -> e.getValue().sample.display().artistName(), String.CASE_INSENSITIVE_ORDER))
                .toList();
        List<ArtistTotal> totals = new ArrayList<>(ranked.size());
        for (Map.Entry<String, Tally> entry : ranked) {
            Tally tally = entry.getValue();
            Display display = tally.sample.display();
            ArtistTotal above = totals.isEmpty() ? null : totals.getLast();
            totals.add(new ArtistTotal(above != null && above.total() == tally.total ? above.rank() : totals.size() + 1,
                    display.artistName(), display.artistId(),
                    display.artistId() != null ? genders.get(display.artistId()) : display.gender(), tally.items.size(),
                    tally.total, allArtists.get(entry.getKey()).total, tally.firstDate, tally.lastDate,
                    percent(tally.total, ranked.getFirst().getValue().total)));
        }
        return totals;
    }

    private static List<ItemTotal> itemTotals(Map<String, Tally> items, Map<String, Tally> allItems,
                                              Map<Integer, Integer> plays, IntUnaryOperator entryId) {
        Function<Tally, Integer> playsOf = tally -> {
            Integer itemId = tally.sample.display().itemId();
            return itemId == null ? null : plays.get(entryId.applyAsInt(itemId));
        };
        List<Map.Entry<String, Tally>> ranked = items.entrySet().stream()
                .sorted(Comparator.comparingInt((Map.Entry<String, Tally> e) -> -e.getValue().total)
                        .thenComparingInt(e -> -allItems.get(e.getKey()).total)
                        .thenComparingInt(e -> -Objects.requireNonNullElse(playsOf.apply(e.getValue()), 0))
                        .thenComparingInt(e -> e.getValue().sample.number()))
                .toList();
        List<ItemTotal> totals = new ArrayList<>(ranked.size());
        for (Map.Entry<String, Tally> entry : ranked) {
            Tally tally = entry.getValue();
            ItemTotal above = totals.isEmpty() ? null : totals.getLast();
            totals.add(new ItemTotal(above != null && above.total() == tally.total ? above.rank() : totals.size() + 1,
                    tally.sample.display(), tally.total, allItems.get(entry.getKey()).total, playsOf.apply(tally),
                    tally.firstDate, tally.lastDate, percent(tally.total, ranked.getFirst().getValue().total)));
        }
        return totals;
    }

    // ---------------------------------------------------------------- plays

    /** Plays per song or album, all time or in one year; {@code entryId} adds up the linked versions of a song. */
    private Map<Integer, Integer> playCounts(boolean album, String year, IntUnaryOperator entryId) {
        String where = year == null ? "" : " AND p.play_date >= ? AND p.play_date < ?";
        Object[] params = year == null ? new Object[0]
                : new Object[]{year + "-01-01", (Integer.parseInt(year) + 1) + "-01-01"};
        Map<Integer, Integer> plays = new HashMap<>();
        jdbcTemplate.query((album
                ? "SELECT s.album_id, COUNT(*) FROM Play p JOIN Song s ON s.id = p.song_id WHERE s.album_id IS NOT NULL" + where + " GROUP BY s.album_id"
                : "SELECT p.song_id, COUNT(*) FROM Play p WHERE p.song_id IS NOT NULL" + where + " GROUP BY p.song_id"),
                rs -> {
                    plays.merge(entryId.applyAsInt(rs.getInt(1)), rs.getInt(2), Integer::sum);
                }, params);
        return plays;
    }

    private static Integer mostPlayed(Map<Integer, Integer> plays) {
        return plays.entrySet().stream()
                .max(Map.Entry.<Integer, Integer>comparingByValue().thenComparing(Map.Entry.comparingByKey(Comparator.reverseOrder())))
                .map(Map.Entry::getKey).orElse(null);
    }

    private Map<Integer, String> artistGenders() {
        Map<Integer, String> genders = new HashMap<>();
        jdbcTemplate.query("SELECT id, gender_id FROM Artist", rs -> {
            genders.put(rs.getInt("id"), genderFromId(intOrNull(rs.getObject("gender_id"))));
        });
        return genders;
    }

    // ---------------------------------------------------------------- chart entries

    private List<TopEntry> entries(Chart chart, boolean album, Map<String, Display> displays) {
        return switch (chart) {
            case WEEKLY -> album ? weeklyAlbums(displays) : weeklySongs(displays);
            case HOT100 -> externalEntries(chart, displays, "/misc/billboard-hot-100/recaps?date=", """
                    SELECT chart_date, song_id, artist_name, song_title, NULL AS debut_id
                    FROM billboard_hot100_entry WHERE position = 1 ORDER BY chart_date, id
                    """);
            case TRL -> externalEntries(chart, displays, "/misc/trl/recaps?date=", """
                    SELECT chart_date, NULL AS song_id, artist_name, song_title, debut_id
                    FROM trl_chart_entry WHERE position = 1 ORDER BY chart_date, id
                    """);
            case CUNTDOWN -> externalEntries(chart, displays, "/misc/vatos-cuntdown/recaps?date=", """
                    SELECT chart_date, song_id, artist_name, song_title, NULL AS debut_id
                    FROM vatos_cuntdown_entry WHERE position = 1 AND is_close_call = 0 ORDER BY chart_date, id
                    """);
        };
    }

    private List<TopEntry> weeklySongs(Map<String, Display> displays) {
        List<TopEntry> entries = new ArrayList<>();
        jdbcTemplate.query("""
                SELECT s.id, s.name, ar.name AS artist_name, ar.id AS artist_id, COALESCE(s.override_gender_id, ar.gender_id) AS gender_id, s.album_id,
                       (%s) AS has_image,
                       (%s) AS album_has_image,
                       c.period_start_date, c.period_key, ce.play_count
                FROM ChartEntry ce
                JOIN Chart c ON ce.chart_id = c.id
                JOIN Song s ON ce.song_id = s.id
                JOIN Artist ar ON s.artist_id = ar.id
                LEFT JOIN Album al ON s.album_id = al.id
                WHERE c.chart_type = 'song' AND c.period_type = 'weekly' AND ce.position = 1
                ORDER BY c.period_start_date
                """.formatted(CoverUrls.songHasImageSql("s"), CoverUrls.albumHasImageSql("al")), rs -> {
            String key = String.valueOf(rs.getInt("id"));
            Integer albumId = intOrNull(rs.getObject("album_id"));
            boolean albumImage = albumId != null && rs.getInt("album_has_image") == 1;
            displays.putIfAbsent(key, new Display(Integer.valueOf(key), rs.getString("name"), rs.getString("artist_name"),
                    rs.getInt("artist_id"), genderFromId(intOrNull(rs.getObject("gender_id"))), "/songs/" + key,
                    CoverUrls.song(Integer.valueOf(key), rs.getInt("has_image") == 1, albumId, albumImage)));
            entries.add(new TopEntry(rs.getString("period_start_date"), key,
                    "/charts/weekly/" + rs.getString("period_key"), rs.getInt("play_count")));
        });
        return entries;
    }

    private List<TopEntry> weeklyAlbums(Map<String, Display> displays) {
        List<TopEntry> entries = new ArrayList<>();
        jdbcTemplate.query("""
                SELECT al.id, al.name, ar.name AS artist_name, ar.id AS artist_id, ar.gender_id,
                       (%s) AS has_image,
                       c.period_start_date, c.period_key, ce.play_count
                FROM ChartEntry ce
                JOIN Chart c ON ce.chart_id = c.id
                JOIN Album al ON ce.album_id = al.id
                JOIN Artist ar ON al.artist_id = ar.id
                WHERE c.chart_type = 'album' AND c.period_type = 'weekly' AND ce.position = 1
                ORDER BY c.period_start_date
                """.formatted(CoverUrls.albumHasImageSql("al")), rs -> {
            String key = String.valueOf(rs.getInt("id"));
            displays.putIfAbsent(key, new Display(Integer.valueOf(key), rs.getString("name"), rs.getString("artist_name"),
                    rs.getInt("artist_id"), genderFromId(intOrNull(rs.getObject("gender_id"))), "/albums/" + key,
                    rs.getInt("has_image") == 1 ? CoverUrls.album(Integer.valueOf(key)) : null));
            entries.add(new TopEntry(rs.getString("period_start_date"), key,
                    "/charts/weekly/" + rs.getString("period_key") + "?view=albums", rs.getInt("play_count")));
        });
        return entries;
    }

    /** Gender ids follow the Gender lookup: 1 female, 2 male. */
    static String genderFromId(Integer genderId) {
        if (genderId == null) return null;
        return genderId == 2 ? MALE : genderId == 1 ? FEMALE : null;
    }

    /**
     * Daily (TRL, Cuntdown) or weekly (Hot 100) #1 entries. Linked songs, TRL debuts and unlinked names are
     * looked up in the overview rows so the page shows the same names, gender and covers as the Chart Overview.
     */
    private List<TopEntry> externalEntries(Chart chart, Map<String, Display> displays, String hrefBase, String sql) {
        Map<String, Display> known = new HashMap<>();
        for (SongRow row : chartOverviewService.songRows(chart, new LinkedMultiValueMap<>())) {
            Display display = new Display(row.songId(), row.title(), row.artistName(), row.artistId(), row.gender(),
                    row.songId() == null ? null : "/songs/" + row.songId(), row.coverUrl());
            if (row.runKey() != null) known.putIfAbsent(chart == Chart.TRL ? "d:" + row.runKey() : row.runKey(), display);
            if (row.songId() != null) known.putIfAbsent(String.valueOf(row.songId()), display);
            known.putIfAbsent(nameKey(row.artistName(), row.title()), display);
        }
        List<TopEntry> entries = new ArrayList<>();
        jdbcTemplate.query(sql, rs -> {
            Integer songId = intOrNull(rs.getObject("song_id"));
            Integer debutId = intOrNull(rs.getObject("debut_id"));
            String artist = rs.getString("artist_name");
            String title = rs.getString("song_title");
            String key = songId != null ? String.valueOf(songId) : debutId != null ? "d:" + debutId : nameKey(artist, title);
            if (!displays.containsKey(key)) {
                Display display = known.get(key);
                if (display == null) display = known.get(nameKey(artist, title));
                displays.put(key, display != null ? display
                        : new Display(null, title == null ? "Unknown" : title, artist == null ? "Unknown" : artist, null, null, null, null));
            }
            String date = rs.getString("chart_date");
            entries.add(new TopEntry(date, key, hrefBase + date, null));
        });
        return entries;
    }

    private static String nameKey(String artist, String title) {
        return "n:" + normalize(artist) + "||" + normalize(title);
    }

    private static String normalize(String value) {
        return value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
    }

    private static String displayDate(String isoDate) {
        if (isoDate == null || isoDate.isBlank()) return "";
        try {
            LocalDate date = LocalDate.parse(isoDate.length() > 10 ? isoDate.substring(0, 10) : isoDate);
            return String.format("%02d/%02d/%d", date.getDayOfMonth(), date.getMonthValue(), date.getYear());
        } catch (RuntimeException e) {
            return isoDate;
        }
    }

    private static double percent(int part, int whole) {
        return whole == 0 ? 0 : Math.round(1000.0 * part / whole) / 10.0;
    }

    private static Integer intOrNull(Object value) {
        return value instanceof Number number ? number.intValue() : null;
    }
}
