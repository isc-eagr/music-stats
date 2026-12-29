package library.service;

import library.service.CatalogDetailService.Dimension;
import library.service.CatalogDetailService.GenderSplit;
import library.service.CatalogDetailService.HeroBar;
import library.service.CatalogDetailService.MixUnit;
import library.service.CatalogDetailService.MixTab;
import library.service.CatalogDetailService.PeerRow;
import library.service.CatalogDetailService.Rhythm;
import library.service.CatalogDetailService.Stream;
import library.service.TopLists.TopColumn;
import library.util.CoverUrls;
import library.util.MeasureColors;
import library.util.TimeFormatUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.stereotype.Service;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.TextStyle;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Detail page of a timeframe (day, week, month, season, year, decade). Same layout as the catalog detail pages,
 * with sections that only make sense for a period: who won each slice, streaks, sessions and runs, new vs known, discoveries,
 * comebacks and farewells. Each section adapts its step to the period type.
 */
@Service
public class TimeframeDetailService {

    /** A session ends when the next play is more than this many minutes away. */
    static final int SESSION_GAP_MINUTES = 25;
    /** Same artist back to back at least this many times counts as a run. */
    static final int RUN_MIN = 8;
    private static final int TOP_SIZE = 50;
    private static final DateTimeFormatter DMY = DateTimeFormatter.ofPattern("dd/MM/yyyy");
    /** Dates of the Number ones weeks: 01-Apr-2013. */
    private static final DateTimeFormatter DAY_MONTH_NAME = DateTimeFormatter.ofPattern("dd-MMM-yyyy", Locale.ENGLISH);
    private static final DateTimeFormatter HM = DateTimeFormatter.ofPattern("HH:mm");
    private static final Map<String, List<String>> STEPS = Map.of(
            "decades", List.of("years"), "years", List.of("months", "weeks"), "seasons", List.of("weeks"),
            "months", List.of("days"), "weeks", List.of("days"), "days", List.of("hours"));
    private static final Map<String, List<String>> SLICES = Map.of(
            "decades", List.of("years", "months", "weeks"), "years", List.of("months", "weeks", "days"),
            "seasons", List.of("months", "weeks", "days"), "months", List.of("weeks", "days"),
            "weeks", List.of("days", "sessions"), "days", List.of("sessions", "hours"));
    /** An artist or song played again after at least this many years without a play is a comeback, on every period type (albums: Config page). */
    private static final int COMEBACK_YEARS = 3;
    /** The Mix tabs (Release years follow them) and the river's breakdowns, in this order. */
    private static final List<Dimension> MIX_DIMS = List.of(Dimension.GENRE, Dimension.LANGUAGE, Dimension.ETHNICITY, Dimension.COUNTRY);
    /** The river gives the period's most played values a band each; the rest is folded into Other. */
    private static final int RIVER_BANDS = 5;
    /** Slices past this many label every few on the river's axis, so the labels never overlap. */
    private static final int RIVER_LABELS = 16;

    public record NavLink(String label, String href) {}
    /** One hero standing: a big rank ({@code top} = podium, drawn gold), what it ranks against and a short note. */
    public record Standing(String value, String label, String note, boolean top) {}
    public record ChartLink(String text, String href) {}
    /**
     * One measure of a slice pill: its total, the male share of it (two decimals, no % sign) and the male part, both blank
     * when the total is 0; {@code best} = the slice with the most of that measure.
     */
    public record PillValue(String measure, String value, String male, String maleCount, boolean best) {}
    /** One slice of the Across card: a value per measure, its page link (null without plays) and tooltip. */
    public record Pill(String label, String href, String title, List<PillValue> values) {}
    /** One measure's gender stream of an Across step. */
    public record MeasureStream(String measure, Stream stream) {}
    /** One step of the Across card (months, weeks, days, hours): a stream per measure with a pill per slice. */
    public record Step(String id, String label, List<MeasureStream> streams, List<Pill> pills) {}
    /** Session strip under the hours of a Day page; positions are percentages of the day. */
    public record Segment(double left, double width, String label, String title) {}
    public record Tally(String label, int male, int female, int ties, int malePct, String note) {}
    public record Tick(double left, String kind, String title) {}
    /** A streak: inside the period ({@code left}/{@code width} on the period timeline) or around it ({@code marker} on the streak). */
    public record Streak(String label, String kind, int days, String range, String note, double left, double width, Double marker) {}
    public record Streaks(boolean around, List<Streak> streaks, List<Tick> ticks, List<String> axis) {}
    public record SessionRow(String range, int plays, String length, int barPct, String href) {}
    public record Run(String title, String sub, int plays, String href, String img) {}
    public record Sessions(String count, String perDay, String longest, String longestNote, String longestHref,
                           List<SessionRow> rows, List<Run> runs) {}
    /** {@code split} is the tooltip of the inside vs since bar (counts and the inside share). */
    public record Discovery(String name, String gender, String first, String plays, String since, int insidePct, String split,
                            boolean faded, String href, String img) {}
    /**
     * {@code artists} is the top of the list only; {@code newBy} counts every artist first played in the period
     * {male, female, other}, so the hero's New artists bar is never capped by the list size.
     */
    public record Discoveries(String note, boolean showSince, List<Discovery> artists, List<Discovery> songs, long[] newBy) {}
    public record Comeback(String name, String gender, String sub, String gap, int gapPx, String plays, String href, String img) {}
    /** The longest absences first, up to the list size; {@code note} counts every comeback of the period. */
    public record Comebacks(String note, List<Comeback> rows) {}
    public record Farewell(String name, String gender, String sub, String lifetime, String href, String img) {}
    public record DateBar(String label, int height, int malePct, boolean self, String href, String title) {}
    /** A #1 artist ({@code artist} null), album or song: {@code gender} is m / f / o, {@code plays} its plays in the slice. */
    public record Leader(int id, String name, String artist, String plays, String gender, String href, String img) {}
    /**
     * One slice of a Number ones strip. A month or week: {@code album} / {@code song} are its most played, and a week also
     * has all its {@code plays} (the weekly chart goes by plays, so they are its #1s too). A season or year: its seasonal /
     * yearly chart #1s, null when not charted, with its most played in {@code playsAlbum} / {@code playsSong}.
     */
    public record NumberOne(String label, String href, String plays, String chartHref, boolean draft, Leader album, Leader song,
                            Leader playsAlbum, Leader playsSong) {}

    /**
     * One band of the river: an SVG path over a 1000 x 220 box and its share of the whole period ("45.82%");
     * {@code empty} = the band filling slices with nothing to count.
     */
    public record RiverBand(String name, String color, String path, String share, String values, boolean empty) {}
    /** One slice under the river: its axis label (blank when skipped), page link (null without plays), tooltip and total ("14 plays", null when 0). */
    public record RiverSlice(String label, String href, String title, String name, String total) {}
    /** Share of each slice's {@code measure} per catalog value, for one catalog ({@code dim}) and one Across step. */
    public record River(String dim, String step, String measure, List<RiverBand> bands, List<RiverSlice> slices) {}

    public record Detail(TimeframePeriod period, String name, String eyebrow, String sub, String theme, String listLabel,
                         NavLink prev, NavLink next, List<NavLink> partOf, String containsLabel, List<NavLink> contains,
                         List<Standing> standing, List<HeroBar> bars, List<MixTab> mix, String mixCompare,
                         List<River> rivers, List<Tally> tallies, List<Step> steps, List<Segment> sessionStrip,
                         Streaks streaks, Sessions sessions, String topNote, ChartLink chart, List<TopColumn> tops,
                         List<NumberOne> numberOnes, String numberOnesNote,
                         List<NumberOne> seasonOnes, String seasonOnesNote, List<NewVsKnown.Part> newVsKnown, Discoveries discoveries, Comebacks comebacks,
                         Comebacks albumComebacks, Comebacks songComebacks, List<Farewell> farewells,
                         String peersCaption, String peersNote, List<PeerRow> byPlays, List<PeerRow> byMale, List<DateBar> sameDate,
                         Rhythm rhythm, boolean showWeek, boolean showMonth, long plays, boolean inProgress) {
        /** The measures of the Across card and Mix over time, as The Mix names them. */
        public List<CatalogDetailService.MixMeasure> measures() {
            return CatalogDetailService.MIX_MEASURES;
        }
    }

    /**
     * Album comebacks are worked out while the rest of the page is built, so the page does not wait for them (SQLite WAL
     * allows concurrent readers). A single shared connection (tests, benchmark tools) does one thing after the other.
     */
    private static final ExecutorService ALBUM_COMEBACK_EXECUTOR = Executors.newFixedThreadPool(2, task -> {
        Thread thread = new Thread(task, "album-comebacks");
        thread.setDaemon(true);
        return thread;
    });

    private final JdbcTemplate jdbcTemplate;
    private final Executor albumComebackExecutor;

    public TimeframeDetailService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.albumComebackExecutor = jdbcTemplate.getDataSource() instanceof SingleConnectionDataSource ? Runnable::run : ALBUM_COMEBACK_EXECUTOR;
    }

    private AppConfigService appConfigService;

    /** Optional, so services built by hand (tests) count every song on its own. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setAppConfigService(AppConfigService appConfigService) {
        this.appConfigService = appConfigService;
    }

    private AlbumFullListenCalculator fullListenCalculator;

    /** Optional like the config: without both there are no album comebacks. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setFullListenCalculator(AlbumFullListenCalculator fullListenCalculator) {
        this.fullListenCalculator = fullListenCalculator;
    }

    /** "Combine linked songs" on: a linked group counts as one song, as on the Songs list. */
    private boolean combineLinkedSongs() {
        return appConfigService != null && appConfigService.isCombineLinkedSongsEnabled();
    }

    /** One play with what every section needs; {@code edge} plays (the hours around the period) only extend sessions. */
    private record P(LocalDateTime at, int song, int artist, Integer album, long len, int gender, int artistGender,
                     Map<Dimension, String> keys, String released, boolean remix, boolean edge) {
        LocalDate day() {
            return at.toLocalDate();
        }
    }

    private record Session(LocalDateTime start, LocalDateTime end, List<P> plays) {
        long minutes() {
            return ChronoUnit.MINUTES.between(start, end);
        }
    }

    public Optional<Detail> build(String type, String key) {
        return build(type, key, LocalDate.now());
    }

    /** Builds the page as seen on {@code today}: the current period is "in progress", future periods have no page. */
    public Optional<Detail> build(String type, String key, LocalDate today) {
        Optional<TimeframePeriod> parsed = TimeframePeriod.parse(type, key);
        if (parsed.isEmpty() || parsed.get().from().isAfter(today)) return Optional.empty();
        TimeframePeriod period = parsed.get();
        boolean inProgress = period.contains(today);
        LocalDate last = inProgress ? today : period.to();
        long elapsed = ChronoUnit.DAYS.between(period.from(), last) + 1;

        List<P> all = plays(period.from(), period.to());
        List<P> rows = all.stream().filter(p -> !p.edge).toList();
        CompletableFuture<Comebacks> albumComebacks = CompletableFuture.supplyAsync(() -> albumComebacks(period, rows), albumComebackExecutor);
        Map<LocalDate, long[]> daily = daily();
        Map<Dimension, Map<String, String>> names = lookupNames();
        Map<Integer, Integer> genderIds = genderIds();

        long plays = rows.size(), time = 0;
        long[] playsBy = new long[3], timeBy = new long[3];
        List<Set<Integer>> artistsBy = sets(), albumsBy = sets(), songsBy = sets();
        Set<Integer> artists = new HashSet<>(), albums = new HashSet<>(), songs = new HashSet<>();
        Set<LocalDate> daysPlayed = new HashSet<>();
        // A linked group counts as one song with "Combine linked songs" on, as on the Songs list
        java.util.function.IntUnaryOperator songKey = library.util.LinkedSongSql.songKeys(jdbcTemplate, combineLinkedSongs());
        for (P p : rows) {
            time += p.len;
            artists.add(p.artist);
            songs.add(songKey.applyAsInt(p.song));
            if (p.album != null) albums.add(p.album);
            daysPlayed.add(p.day());
            // Artists and albums go by the artist's own gender (albums have no gender override), as the lists filter them
            if (p.artistGender >= 0) {
                artistsBy.get(p.artistGender).add(p.artist);
                if (p.album != null) albumsBy.get(p.artistGender).add(p.album);
            }
            if (p.gender < 0) continue;
            playsBy[p.gender]++;
            timeBy[p.gender] += p.len;
            songsBy.get(p.gender).add(songKey.applyAsInt(p.song));
        }
        String theme = playsBy[0] > playsBy[1] ? "gender-male" : playsBy[1] > playsBy[0] ? "gender-female" : "";
        String range = "listenedDateFrom=" + period.from() + "&listenedDateTo=" + period.to() + "&periodLabel=" + enc(period.name());

        // Gender split of the hero's Artists / Albums / Songs / Plays / Time bars, genres and the mixes
        String[] lists = {"artists", "albums", "songs"};
        long[][] counts = {sizes(artistsBy), sizes(albumsBy), sizes(songsBy)};
        GenderSplit[] splits = new GenderSplit[5];
        List<TopLists.ListLinks> links = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            String list = "/" + lists[i] + "?" + range + "&view=table";
            String base = list + "&genderMode=includes&gender=";
            splits[i] = CatalogDetailService.split(counts[i], TimeframeDetailService::fmt,
                    genderIds.containsKey(0) ? base + genderIds.get(0) : null, genderIds.containsKey(1) ? base + genderIds.get(1) : null);
            links.add(new TopLists.ListLinks(list, splits[i].maleHref(), splits[i].femaleHref()));
        }
        splits[3] = CatalogDetailService.split(playsBy, TimeframeDetailService::fmt, null, null);
        splits[4] = CatalogDetailService.split(timeBy, TimeFormatUtils::formatTime, null, null);
        // The Mix compares each value's share with the hero's comparison period (to the same day while in progress)
        TimeframePeriod comparison = period.comparison();
        LocalDate compEnd = inProgress ? comparison.from().plusDays(elapsed - 1) : comparison.to();
        String compName = comparison.name() + (inProgress ? " to date" : "");
        List<MixUnit> units = rows.stream().map(p -> new MixUnit(p.keys, p.released, p.artist, p.album, songKey.applyAsInt(p.song), 1, p.len,
                p.gender)).toList();
        List<MixUnit> before = comparisonUnits(comparison.from(), compEnd, songKey);
        // Artists and albums as the period's lists show them: whoever was played, by their own values
        CatalogDetailService.MixLevels levels = CatalogDetailService.MixLevels.load(jdbcTemplate);
        CatalogDetailService.MixScope scope = CatalogDetailService.MixScope.played(units);
        List<MixTab> mix = new ArrayList<>();
        for (Dimension dim : MIX_DIMS) {
            mix.add(CatalogDetailService.mixTab(units, CatalogDetailService.MixBy.of(dim), k -> label(dim, k, names), k -> CatalogDetailService.mixQuery(range, dim, k), scope, before, levels));
        }
        mix.add(CatalogDetailService.mixTab(units, CatalogDetailService.MixBy.RELEASE_YEAR, CatalogDetailService::releaseLabel,
                k -> CatalogDetailService.releaseQuery(range, k), scope, before, levels));
        // The river's bands go by each measure's period totals, worked out once for every step
        Map<String, Map<String, Long>> periodTotals = new HashMap<>();
        int[] whole = new int[rows.size()];
        for (Dimension d : MIX_DIMS) {
            for (int m = 0; m < MEASURE_COUNT; m++) periodTotals.put(d.param + m, measureCounts(rows, whole, 1, m, d, levels, songKey).get(0));
        }
        List<River> rivers = new ArrayList<>();
        List<Step> steps = new ArrayList<>();
        for (String step : STEPS.get(type)) {
            List<String[]> slices = slices(period, step, last);
            int[] sliceOf = sliceIndex(rows, slices, step);
            for (Dimension d : MIX_DIMS) {
                for (int m = 0; m < MEASURE_COUNT; m++) {
                    rivers.add(river(rows, slices, sliceOf, step, d, m, periodTotals.get(d.param + m), levels, songKey, names));
                }
            }
            steps.add(step(rows, slices, sliceOf, step, songKey));
        }

        // Slices, sessions and who won each slice
        List<Session> sessions = sessions(all, period);
        List<Tally> tallies = new ArrayList<>();
        for (String slice : SLICES.get(type)) tallies.add(tally(rows, sessions, period, slice));
        List<Segment> strip = "days".equals(type) ? strip(sessions, period) : List.of();

        Streaks streaks = streaks(period, daily, last);
        Sessions sessionCard = sessionCard(sessions, period, daysPlayed.size());

        // Lifetime numbers of the period's artists: discoveries, comebacks, farewells
        Map<Integer, Object[]> artistNames = artistInfo(artists);
        Map<Integer, String[]> life = artistLife(period);
        Map<Integer, Long> inside = rows.stream().collect(Collectors.groupingBy(P::artist, Collectors.counting()));
        Map<Integer, LocalDateTime> firstInside = new HashMap<>();
        for (P p : rows) firstInside.putIfAbsent(p.artist, p.at);

        List<TopColumn> tops = tops(rows, artistNames, links);
        String topNote = TopLists.maleNote(tops.get(0));
        List<NumberOne> numberOnes = numberOnes(period, rows, last);
        List<NumberOne> seasonOnes = "years".equals(type) ? seasonOnes(period, rows, last) : List.of();

        List<NewVsKnown.Part> newVsKnown = newVsKnown(rows, songKey);

        Discoveries discoveries = discoveries(period, rows, life, inside, artistNames, inProgress);
        Comebacks comebacks = artistComebacks(period, life, inside, firstInside, artistNames);
        Comebacks songComebacks = songComebacks(period, rows, songKey);
        List<Farewell> farewells = inProgress ? List.of() : farewells(period, life, artistNames, today);

        // Peers of the same type (same season for seasons) from the daily totals
        Map<String, long[]> peerTotals = new HashMap<>();
        Map<String, TimeframePeriod> peerPeriods = new HashMap<>();
        for (var e : daily.entrySet()) {
            TimeframePeriod p = TimeframePeriod.of(type, e.getKey());
            if (!p.season().equals(period.season())) continue;
            peerPeriods.putIfAbsent(p.key(), p);
            long[] t = peerTotals.computeIfAbsent(p.key(), k -> new long[4]);
            for (int i = 0; i < 4; i++) t[i] += e.getValue()[i];
        }
        List<PeerRow> byPlays = new ArrayList<>(), byMale = new ArrayList<>();
        int[] ranks = peers(peerTotals, peerPeriods, key, byPlays, byMale);
        TimeframePeriod current = TimeframePeriod.of(type, today);
        boolean currentIsPeer = peerTotals.containsKey(current.key());
        String peersCaption = "Where " + period.name() + " sits among all " + peerTotals.size() + " " + period.plural();
        String peersNote = currentIsPeer ? current.name() + " still in progress" : "All time";

        List<DateBar> sameDate = "days".equals(type) ? sameDate(period, daily) : List.of();

        // Hero
        long[] compTotals = sum(daily, comparison.from(), compEnd);
        long[] compDistinct = distinctCounts(comparison.from(), compEnd);
        List<HeroBar> bars = bars(period, plays, time, artists.size(), albums.size(), songs.size(), splits,
                discoveries.newBy(), compTotals, compDistinct, compName, links);
        List<Standing> standing = standing(period, ranks, peerTotals.size(), playsBy, inProgress);

        String sub;
        if ("days".equals(type)) {
            sub = rows.isEmpty() ? "No plays this day" : "First play " + rows.get(0).at.format(HM) + " · last play "
                    + rows.get(rows.size() - 1).at.format(HM);
        } else {
            sub = period.from().format(DMY) + " – " + (inProgress ? "today " + today.format(DMY) + " · day " + elapsed + " of "
                    + period.days() : period.to().format(DMY) + " · " + period.days() + " days");
        }
        String eyebrow = "days".equals(type)
                ? "Day · " + period.from().getDayOfWeek().getDisplayName(TextStyle.FULL, Locale.ENGLISH)
                : period.typeLabel() + (inProgress ? " · in progress" : " · listened");
        TimeframePeriod prev = period.previous();
        TimeframePeriod next = period.next();
        NavLink prevLink = new NavLink(prev.name(), prev.href());
        NavLink nextLink = next.from().isAfter(today) ? null : new NavLink(next.name(), next.href());

        Rhythm rhythm = rhythm(rows);
        // When you play it skips what the Across card already shows or what would be mostly blank: Day of week on a
        // week (its days are the Across step), Month of year below a decade (a year's months are its Across step, a
        // season or month only fills a few bars). Day pages hide the whole card.
        boolean showWeek = !"weeks".equals(type);
        boolean showMonth = "decades".equals(type);
        return Optional.of(new Detail(period, period.name(), eyebrow, sub, theme, capitalize(type), prevLink, nextLink,
                partOf(period), "days".equals(type) ? "Same date" : "Contains", contains(period, daily, today),
                standing, bars, mix, "vs " + compName, rivers, tallies, steps, strip, streaks, sessionCard, topNote, chartLink(period), tops,
                numberOnes, numberOnesNote(numberOnes, "years".equals(type)), seasonOnes, numberOnesNote(seasonOnes, false), newVsKnown, discoveries, comebacks, albumComebacks.join(), songComebacks, farewells,
                peersCaption, peersNote, trim(byPlays), trim(byMale), sameDate, rhythm, showWeek, showMonth, plays, inProgress));
    }

    // ── Data ──

    /** The plays between two days (inclusive), plus the {@code edge} ones around them. */
    private List<P> plays(LocalDate from, LocalDate to) {
        String keys = String.join(", ", java.util.Arrays.stream(Dimension.values()).map(d -> d.songExpr + " AS k_" + d.param).toList());
        LocalDateTime start = from.atStartOfDay(), end = to.plusDays(1).atStartOfDay();
        LocalDateTime headFrom = start.minusHours(6), tailTo = end.plusHours(6);
        return jdbcTemplate.query("SELECT p.play_date AS d, s.id AS sid, s.artist_id AS aid, s.album_id AS alid,"
                + " COALESCE(s.length_seconds, 0) AS len, gn.name AS gname, ag.name AS agname, " + CatalogFilters.RELEASE_EXPR + " AS released,"
                + " s.name IS NULL OR LOWER(s.name) LIKE '%remix%' AS remix, " + keys
                + " FROM Play p JOIN Song s ON s.id = p.song_id JOIN Artist ar ON ar.id = s.artist_id"
                + " LEFT JOIN Album al ON al.id = s.album_id"
                + " LEFT JOIN Gender gn ON gn.id = COALESCE(s.override_gender_id, ar.gender_id)"
                + " LEFT JOIN Gender ag ON ag.id = ar.gender_id"
                + " WHERE p.play_date >= ? AND p.play_date < ? ORDER BY p.play_date, p.id", (rs, i) -> {
                    LocalDateTime at = parse(rs.getString("d"));
                    Map<Dimension, String> k = new HashMap<>();
                    for (Dimension d : Dimension.values()) k.put(d, rs.getString("k_" + d.param));
                    int album = rs.getInt("alid");
                    Integer albumId = rs.wasNull() ? null : album;
                    boolean edge = at.isBefore(start) || !at.isBefore(end);
                    return new P(at, rs.getInt("sid"), rs.getInt("aid"), albumId, rs.getLong("len"),
                            CatalogDetailService.bucket(rs.getString("gname")), CatalogDetailService.bucket(rs.getString("agname")), k, rs.getString("released"), rs.getBoolean("remix"), edge);
                }, sqlTime(headFrom), sqlTime(tailTo));
    }

    /** Plays, male plays, female plays and seconds per day, over every play ever. */
    private Map<LocalDate, long[]> daily() {
        Map<LocalDate, long[]> out = new TreeMap<>();
        jdbcTemplate.query("SELECT SUBSTR(p.play_date, 1, 10) AS d, gn.name AS gname, COUNT(*) AS n,"
                + " SUM(COALESCE(s.length_seconds, 0)) AS secs FROM Play p JOIN Song s ON s.id = p.song_id"
                + " JOIN Artist ar ON ar.id = s.artist_id LEFT JOIN Gender gn ON gn.id = COALESCE(s.override_gender_id, ar.gender_id)"
                + " WHERE p.play_date IS NOT NULL GROUP BY 1, 2", (RowCallbackHandler) rs -> {
                    String d = rs.getString("d");
                    if (d == null || d.length() < 10) return;
                    LocalDate day;
                    try {
                        day = LocalDate.parse(d);
                    } catch (RuntimeException e) {
                        return;
                    }
                    long[] v = out.computeIfAbsent(day, x -> new long[4]);
                    long n = rs.getLong("n");
                    int g = CatalogDetailService.bucket(rs.getString("gname"));
                    v[0] += n;
                    if (g == 0) v[1] += n;
                    if (g == 1) v[2] += n;
                    v[3] += rs.getLong("secs");
                });
        return out;
    }

    /** Per artist of the period: {first play, last play, lifetime plays, last play before the period, plays after it}. */
    private Map<Integer, String[]> artistLife(TimeframePeriod period) {
        String from = period.from().toString(), after = period.to().plusDays(1).toString();
        Map<Integer, String[]> out = new HashMap<>();
        jdbcTemplate.query("SELECT s.artist_id AS aid, MIN(p.play_date) AS f, MAX(p.play_date) AS l, COUNT(*) AS n,"
                + " MAX(CASE WHEN p.play_date < ? THEN p.play_date END) AS prev,"
                + " SUM(CASE WHEN p.play_date >= ? THEN 1 ELSE 0 END) AS later"
                + " FROM Play p JOIN Song s ON s.id = p.song_id WHERE s.artist_id IN (SELECT DISTINCT s2.artist_id FROM Play p2"
                + " JOIN Song s2 ON s2.id = p2.song_id WHERE p2.play_date >= ? AND p2.play_date < ?) GROUP BY s.artist_id",
                (RowCallbackHandler) rs -> out.put(rs.getInt("aid"), new String[]{rs.getString("f"), rs.getString("l"),
                        rs.getString("n"), rs.getString("prev"), rs.getString("later")}), from, after, from, after);
        return out;
    }

    private long[] distinctCounts(LocalDate from, LocalDate to) {
        return jdbcTemplate.queryForObject(library.util.LinkedSongSql.apply("SELECT COUNT(DISTINCT s.artist_id) AS a, COUNT(DISTINCT s.album_id) AS al,"
                + " COUNT(DISTINCT {SONG_KEY}) AS so FROM Play p JOIN Song s ON s.id = p.song_id {SONG_LINK_JOIN}"
                + " WHERE p.play_date >= ? AND p.play_date < ?", combineLinkedSongs()),
                (rs, i) -> new long[]{rs.getLong("a"), rs.getLong("al"), rs.getLong("so")}, from.toString(), to.plusDays(1).toString());
    }

    /** Artist id to {name, gender bucket}. */
    private Map<Integer, Object[]> artistInfo(Collection<Integer> ids) {
        Map<Integer, Object[]> out = new HashMap<>();
        if (ids.isEmpty()) return out;
        jdbcTemplate.query("SELECT ar.id, ar.name, gn.name AS gname FROM Artist ar LEFT JOIN Gender gn ON gn.id = ar.gender_id",
                (RowCallbackHandler) rs -> {
                    if (ids.contains(rs.getInt("id"))) {
                        out.put(rs.getInt("id"), new Object[]{rs.getString("name"), CatalogDetailService.bucket(rs.getString("gname"))});
                    }
                });
        return out;
    }

    private Map<Dimension, Map<String, String>> lookupNames() {
        Map<Dimension, Map<String, String>> names = new HashMap<>();
        for (Dimension d : Dimension.values()) {
            if (d.byName()) continue;
            Map<String, String> m = new HashMap<>();
            jdbcTemplate.query("SELECT id, name FROM " + d.table, (RowCallbackHandler) rs -> m.put(rs.getString("id"), rs.getString("name")));
            names.put(d, m);
        }
        return names;
    }

    private Map<Integer, Integer> genderIds() {
        Map<Integer, Integer> ids = new HashMap<>();
        jdbcTemplate.query("SELECT id, name FROM Gender ORDER BY id", (RowCallbackHandler) rs -> {
            int b = CatalogDetailService.bucket(rs.getString("name"));
            if (b == 0 || b == 1) ids.putIfAbsent(b, rs.getInt("id"));
        });
        return ids;
    }

    // ── Breakdowns ──

    /**
     * The comparison period's plays between two days (inclusive), one unit per song with its plays and time, so The Mix
     * can count the same artists, albums, songs, plays and time there.
     */
    private List<MixUnit> comparisonUnits(LocalDate from, LocalDate to, java.util.function.IntUnaryOperator songKey) {
        String keys = MIX_DIMS.stream().map(d -> d.songExpr + " AS k_" + d.param).collect(Collectors.joining(", "));
        return jdbcTemplate.query("SELECT s.id AS sid, s.artist_id AS aid, s.album_id AS alid, gn.name AS gname, "
                + CatalogFilters.RELEASE_EXPR + " AS released, " + keys + ", COUNT(*) AS n, SUM(COALESCE(s.length_seconds, 0)) AS secs"
                + " FROM Play p JOIN Song s ON s.id = p.song_id JOIN Artist ar ON ar.id = s.artist_id"
                + " LEFT JOIN Album al ON al.id = s.album_id"
                + " LEFT JOIN Gender gn ON gn.id = COALESCE(s.override_gender_id, ar.gender_id)"
                + " WHERE p.play_date >= ? AND p.play_date < ? GROUP BY s.id", (rs, i) -> {
                    Map<Dimension, String> k = new HashMap<>();
                    for (Dimension d : MIX_DIMS) k.put(d, rs.getString("k_" + d.param));
                    int album = rs.getInt("alid");
                    Integer albumId = rs.wasNull() ? null : album;
                    return new MixUnit(k, rs.getString("released"), rs.getInt("aid"), albumId, songKey.applyAsInt(rs.getInt("sid")), rs.getLong("n"),
                            rs.getLong("secs"), CatalogDetailService.bucket(rs.getString("gname")));
                }, sqlTime(from.atStartOfDay()), sqlTime(to.plusDays(1).atStartOfDay()));
    }

    // ── How the mix moved: the river ──

    /** Measures counted per slice, in The Mix's order: artists, albums, songs, plays, time. */
    private static final int MEASURE_COUNT = CatalogDetailService.MIX_MEASURES.size();

    /** Slice of each row for a step: its index in {@code slices}, -1 when outside them. */
    private static int[] sliceIndex(List<P> rows, List<String[]> slices, String step) {
        Map<String, Integer> index = new HashMap<>();
        for (int i = 0; i < slices.size(); i++) index.put(slices.get(i)[0], i);
        Map<LocalDate, String> cache = new HashMap<>();
        int[] out = new int[rows.size()];
        for (int j = 0; j < rows.size(); j++) {
            P p = rows.get(j);
            String k = "hours".equals(step) ? sliceKey(p, step) : cache.computeIfAbsent(p.day(), d -> TimeframePeriod.of(step, d).key());
            out[j] = index.getOrDefault(k, -1);
        }
        return out;
    }

    /**
     * Measure {@code m} per value of {@code dim} (null = unset) in each of {@code n} slices, as The Mix counts it: artists by
     * the artist's own value and albums by the album's (each once per slice), songs (once per slice), plays and time by the
     * song's value.
     */
    private static List<Map<String, Long>> measureCounts(List<P> rows, int[] sliceOf, int n, int m, Dimension dim,
                                                         CatalogDetailService.MixLevels levels, java.util.function.IntUnaryOperator songKey) {
        List<Map<String, Long>> out = new ArrayList<>();
        List<Set<Integer>> seen = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            out.add(new HashMap<>());
            seen.add(new HashSet<>());
        }
        for (int j = 0; j < rows.size(); j++) {
            int i = sliceOf[j];
            if (i < 0) continue;
            P p = rows.get(j);
            String v;
            long w = 1;
            if (m == 0) {
                if (!seen.get(i).add(p.artist)) continue;
                v = levels.artistValue(p.artist, dim);
            } else if (m == 1) {
                if (p.album == null || !seen.get(i).add(p.album)) continue;
                v = levels.albumValue(p.album, dim);
            } else if (m == 2) {
                if (!seen.get(i).add(songKey.applyAsInt(p.song))) continue;
                v = p.keys.get(dim);
            } else {
                v = p.keys.get(dim);
                if (m == 4) w = p.len;
            }
            out.get(i).merge(v, w, Long::sum);
        }
        return out;
    }

    /** A measure's amount with its unit: "14 plays", "1 artist", "2h 05m listened". */
    private static String amount(int m, long v) {
        if (m == 4) return TimeFormatUtils.formatTime(v) + " listened";
        String unit = CatalogDetailService.MIX_MEASURES.get(m).id();
        return fmt(v) + " " + (v == 1 ? unit.substring(0, unit.length() - 1) : unit);
    }

    /**
     * Share of each slice's measure {@code m} per value of {@code dim}: the period's {@value #RIVER_BANDS} top values (by
     * {@code periodTotals}) get a band each, the rest (unset included) is Other, and slices with nothing to count fill an
     * empty band so the chart never dips. Points sit in the middle of each slice so they line up with the slice links.
     */
    private static River river(List<P> rows, List<String[]> slices, int[] sliceOf, String step, Dimension dim, int m,
                               Map<String, Long> periodTotals, CatalogDetailService.MixLevels levels,
                               java.util.function.IntUnaryOperator songKey, Map<Dimension, Map<String, String>> names) {
        int n = slices.size();
        List<String> top = periodTotals.entrySet().stream().filter(e -> e.getKey() != null && e.getValue() > 0)
                .sorted(Map.Entry.<String, Long>comparingByValue().reversed()).limit(RIVER_BANDS).map(Map.Entry::getKey).toList();
        int other = top.size();
        long all = periodTotals.values().stream().mapToLong(Long::longValue).sum();
        long[] bandTotals = new long[top.size() + 1];
        for (int b = 0; b < top.size(); b++) bandTotals[b] = periodTotals.get(top.get(b));
        bandTotals[other] = all - java.util.Arrays.stream(bandTotals, 0, other).sum();
        long[][] counts = new long[n][top.size() + 1];
        long[] totals = new long[n], plays = new long[n];
        for (int i : sliceOf) if (i >= 0) plays[i]++;
        List<Map<String, Long>> perSlice = measureCounts(rows, sliceOf, n, m, dim, levels, songKey);
        for (int i = 0; i < n; i++) {
            for (Map.Entry<String, Long> e : perSlice.get(i).entrySet()) {
                int b = top.indexOf(e.getKey());
                counts[i][b < 0 ? other : b] += e.getValue();
                totals[i] += e.getValue();
            }
        }

        // x: the middle of each slice, plus both edges so the bands fill the whole width
        double[] x = new double[n + 2];
        x[0] = 0;
        x[n + 1] = 1000;
        for (int i = 0; i < n; i++) x[i + 1] = (i + 0.5) * 1000.0 / n;
        double[] lower = new double[n + 2];
        java.util.Arrays.fill(lower, 220);
        List<RiverBand> bands = new ArrayList<>();
        boolean anyEmpty = java.util.Arrays.stream(totals).anyMatch(t -> t == 0);
        // Only albums and time can be 0 in a slice with plays (songs without an album or a length)
        String emptyName = m == 1 ? "No albums" : m == 4 ? "No time" : "No plays";
        for (int b = 0; b <= top.size() + (anyEmpty ? 1 : 0); b++) {
            boolean empty = b == top.size() + 1;
            if (!empty && bandTotals[b] == 0) continue;
            double[] upper = new double[n + 2];
            StringJoiner values = new StringJoiner(",");
            for (int i = 0; i < n; i++) {
                double s = totals[i] == 0 ? (empty ? 1 : 0) : (empty ? 0 : counts[i][b] / (double) totals[i]);
                upper[i + 1] = Math.max(0, lower[i + 1] - s * 220);
                values.add(String.format(Locale.US, "%.2f", s * 100));
            }
            upper[0] = upper[1];
            upper[n + 1] = upper[n];
            String name = empty ? emptyName : b == other ? "Other" : label(dim, top.get(b), names);
            // Bands take the catalog's measure colour, shaded by rank (genre violet, language teal, ...)
            String color = empty ? MeasureColors.EMPTY : b == other ? MeasureColors.OTHER : MeasureColors.shade(dim.param, b, RIVER_BANDS);
            bands.add(new RiverBand(name, color, CatalogDetailService.area(x, lower, upper),
                    empty ? "" : CatalogDetailService.pct2(bandTotals[b], all) + "%", values.toString(), empty));
            lower = upper;
        }

        int every = n > RIVER_LABELS ? (int) Math.ceil(n / (double) RIVER_LABELS) : 1;
        List<RiverSlice> out = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            String[] s = slices.get(i);
            StringBuilder title = new StringBuilder(s[3]).append(": ").append(amount(m, totals[i]));
            final int row = i;
            java.util.stream.IntStream.range(0, top.size() + 1).boxed().filter(b -> counts[row][b] > 0)
                    .sorted(Comparator.comparingLong(b -> -counts[row][b]))
                    .forEach(b -> title.append(" · ").append(b == other ? "Other" : label(dim, top.get(b), names)).append(' ')
                            .append(CatalogDetailService.pct2(counts[row][b], totals[row])).append('%'));
            out.add(new RiverSlice(i % every == 0 ? s[1] : "", plays[i] == 0 ? null : s[2], title.toString(), s[3],
                    totals[i] == 0 ? null : amount(m, totals[i])));
        }
        return new River(dim.param, step, CatalogDetailService.MIX_MEASURES.get(m).id(), bands, out);
    }

    // ── Across the period and who won each slice ──

    /** Slice key of a play for a step: a sub period key, or the hour for "hours". */
    private static String sliceKey(P p, String step) {
        return "hours".equals(step) ? String.valueOf(p.at.getHour()) : TimeframePeriod.of(step, p.day()).key();
    }

    private static Map<String, long[][]> bySlice(List<P> rows, String step) {
        Map<String, long[][]> out = new HashMap<>();
        Map<LocalDate, String> cache = new HashMap<>();
        for (P p : rows) {
            String k = "hours".equals(step) ? sliceKey(p, step) : cache.computeIfAbsent(p.day(), d -> TimeframePeriod.of(step, d).key());
            long[][] v = out.computeIfAbsent(k, x -> new long[2][3]);
            int g = p.gender < 0 ? 2 : p.gender;
            v[0][g]++;
            v[1][g] += p.len;
        }
        return out;
    }

    /** The slices of a step up to {@code last}, each as {key, short label, page link (null for hours), full name}. */
    private static List<String[]> slices(TimeframePeriod period, String step, LocalDate last) {
        List<String[]> out = new ArrayList<>();
        if ("hours".equals(step)) {
            for (int h = 0; h < 24; h++) out.add(new String[]{String.valueOf(h), String.valueOf(h), null, String.format("%02d:00", h)});
        } else {
            for (TimeframePeriod c : period.children(step)) {
                if (c.from().isAfter(last)) break;
                out.add(new String[]{c.key(), c.shortName(period.type()), c.href(), c.name()});
            }
        }
        return out;
    }

    /**
     * The Across card's step: per slice and measure the {male, female, other} split, artists and albums by the artist's
     * gender (each once per slice), songs (once per slice), plays and time by the song's gender.
     */
    private static Step step(List<P> rows, List<String[]> slices, int[] sliceOf, String step, java.util.function.IntUnaryOperator songKey) {
        int n = slices.size();
        long[][][] by = new long[n][MEASURE_COUNT][3];
        long[] plays = new long[n];
        List<List<Set<Integer>>> seen = new ArrayList<>();
        for (int i = 0; i < n; i++) seen.add(List.of(new HashSet<>(), new HashSet<>(), new HashSet<>()));
        for (int j = 0; j < rows.size(); j++) {
            int i = sliceOf[j];
            if (i < 0) continue;
            P p = rows.get(j);
            int g = p.gender < 0 ? 2 : p.gender, ag = p.artistGender < 0 ? 2 : p.artistGender;
            if (seen.get(i).get(0).add(p.artist)) by[i][0][ag]++;
            if (p.album != null && seen.get(i).get(1).add(p.album)) by[i][1][ag]++;
            if (seen.get(i).get(2).add(songKey.applyAsInt(p.song))) by[i][2][g]++;
            by[i][3][g]++;
            by[i][4][g] += p.len;
            plays[i]++;
        }
        long[] best = new long[MEASURE_COUNT];
        List<MeasureStream> streams = new ArrayList<>();
        for (int m = 0; m < MEASURE_COUNT; m++) {
            List<long[]> series = new ArrayList<>();
            for (int i = 0; i < n; i++) {
                series.add(by[i][m]);
                best[m] = Math.max(best[m], total(by[i][m]));
            }
            streams.add(new MeasureStream(CatalogDetailService.MIX_MEASURES.get(m).id(), CatalogDetailService.paths(series)));
        }
        List<Pill> pills = new ArrayList<>();
        for (int i = 0; i < n; i++) {
            String[] s = slices.get(i);
            List<PillValue> values = new ArrayList<>();
            StringJoiner title = new StringJoiner(" · ", s[3] + ": ", "");
            for (int m = 0; m < MEASURE_COUNT; m++) {
                long[] v = by[i][m];
                long total = total(v);
                java.util.function.LongFunction<String> f = m == 4 ? TimeFormatUtils::formatHoursMinutes : TimeframeDetailService::fmt;
                values.add(new PillValue(CatalogDetailService.MIX_MEASURES.get(m).id(), f.apply(total),
                        total == 0 ? "" : CatalogDetailService.malePct2(v), total == 0 ? "" : f.apply(v[0]), best[m] > 0 && total == best[m]));
                if (plays[i] > 0) title.add(amount(m, total));
            }
            pills.add(new Pill(s[1], plays[i] == 0 ? null : s[2], plays[i] == 0 ? s[3] + ": no plays" : title.toString(), values));
        }
        return new Step(step, capitalize(step), streams, pills);
    }

    private static long total(long[] v) {
        return v[0] + v[1] + v[2];
    }

    private static Tally tally(List<P> rows, List<Session> sessions, TimeframePeriod period, String slice) {
        List<String[]> labelled = new ArrayList<>();   // label, male, female
        if ("sessions".equals(slice)) {
            for (Session s : sessions) {
                long m = s.plays.stream().filter(p -> p.gender == 0).count(), f = s.plays.stream().filter(p -> p.gender == 1).count();
                labelled.add(new String[]{s.start.format(HM) + " – " + s.end.format(HM), String.valueOf(m), String.valueOf(f)});
            }
        } else {
            Map<String, long[][]> data = bySlice(rows, slice);
            if ("hours".equals(slice)) {
                for (int h = 0; h < 24; h++) {
                    long[][] v = data.get(String.valueOf(h));
                    if (v != null) labelled.add(new String[]{String.format("%02d:00", h), String.valueOf(v[0][0]), String.valueOf(v[0][1])});
                }
            } else {
                for (TimeframePeriod c : period.children(slice)) {
                    long[][] v = data.get(c.key());
                    if (v != null) labelled.add(new String[]{c.shortName(period.type()), String.valueOf(v[0][0]), String.valueOf(v[0][1])});
                }
            }
        }
        int male = 0, female = 0, ties = 0;
        List<String> femaleWon = new ArrayList<>();
        String closest = null;
        double closestGap = Double.MAX_VALUE;
        long closestMale = 0, closestTotal = 0;
        for (String[] s : labelled) {
            long m = Long.parseLong(s[1]), f = Long.parseLong(s[2]);
            if (m + f == 0) continue;
            if (m > f) male++;
            else if (f > m) {
                female++;
                femaleWon.add(s[0]);
            } else ties++;
            double gap = Math.abs(m - f) / (double) (m + f);
            if (gap < closestGap) {
                closestGap = gap;
                closest = s[0];
                closestMale = m;
                closestTotal = m + f;
            }
        }
        String note;
        if (female > 0 && female <= 6) note = "female: " + String.join(" · ", femaleWon);
        else if (closest == null) note = "no plays";
        else if (female == 0 && ties == 0 && closestMale == closestTotal) note = "every one 100.00% male";
        else note = "closest: " + closest + " · " + fmt(closestMale) + " of " + fmt(closestTotal) + " male · "
                    + CatalogDetailService.pct2(closestMale, closestTotal) + "%";
        int won = male + female;
        return new Tally(capitalize(slice), male, female, ties, won == 0 ? 0 : (int) Math.round(male * 100.0 / won), note);
    }

    private static List<Segment> strip(List<Session> sessions, TimeframePeriod period) {
        LocalDateTime dayStart = period.from().atStartOfDay();
        List<Segment> out = new ArrayList<>();
        for (Session s : sessions) {
            double left = ChronoUnit.MINUTES.between(dayStart, s.start) * 100.0 / 1440;
            double width = Math.max(0.6, Math.min(100 - left, s.minutes() * 100.0 / 1440));
            out.add(new Segment(round1(left), round1(width), String.valueOf(s.plays.size()),
                    s.start.format(HM) + " – " + s.end.format(HM) + " · " + s.plays.size() + " plays"));
        }
        return out;
    }

    // ── Streaks ──

    private record Span(LocalDate start, LocalDate end) {
        int days() {
            return (int) ChronoUnit.DAYS.between(start, end) + 1;
        }
    }

    private static boolean played(Map<LocalDate, long[]> daily, LocalDate d) {
        long[] v = daily.get(d);
        return v != null && v[0] > 0;
    }

    private static boolean maleWon(Map<LocalDate, long[]> daily, LocalDate d) {
        long[] v = daily.get(d);
        return v != null && v[1] > v[2];
    }

    private static Span spanAround(Map<LocalDate, long[]> daily, LocalDate d, java.util.function.BiPredicate<Map<LocalDate, long[]>, LocalDate> ok) {
        if (!ok.test(daily, d)) return null;
        LocalDate a = d, b = d;
        while (ok.test(daily, a.minusDays(1))) a = a.minusDays(1);
        while (ok.test(daily, b.plusDays(1))) b = b.plusDays(1);
        return new Span(a, b);
    }

    private static Span longestInside(Map<LocalDate, long[]> daily, LocalDate from, LocalDate to,
                                      java.util.function.BiPredicate<Map<LocalDate, long[]>, LocalDate> ok) {
        Span best = null;
        LocalDate start = null;
        for (LocalDate d = from; !d.isAfter(to); d = d.plusDays(1)) {
            if (ok.test(daily, d)) {
                if (start == null) start = d;
                Span s = new Span(start, d);
                if (best == null || s.days() > best.days()) best = s;
            } else start = null;
        }
        return best;
    }

    static Streaks streaks(TimeframePeriod period, Map<LocalDate, long[]> daily, LocalDate last) {
        boolean around = "days".equals(period.type()) || "weeks".equals(period.type());
        List<Streak> out = new ArrayList<>();
        if (around) {
            for (int i = 0; i < 2; i++) {
                java.util.function.BiPredicate<Map<LocalDate, long[]>, LocalDate> ok = i == 0 ? TimeframeDetailService::played : TimeframeDetailService::maleWon;
                Span best = null;
                for (LocalDate d = period.from(); !d.isAfter(last); d = d.plusDays(1)) {
                    Span s = spanAround(daily, d, ok);
                    if (s != null && (best == null || s.days() > best.days())) best = s;
                }
                String label = i == 0 ? "Listening streak" : "Male-won streak";
                if (best == null) {
                    out.add(new Streak(label, i == 0 ? "listen" : "male", 0, null,
                            i == 0 ? "No plays, no streak" : "No male-won streak touches this " + period.typeLabel().toLowerCase(Locale.ROOT), 0, 0, null));
                    continue;
                }
                LocalDate mark = best.start().isAfter(period.from()) ? best.start() : period.from();
                double marker = best.days() <= 1 ? 50 : ChronoUnit.DAYS.between(best.start(), mark) * 100.0 / (best.days() - 1);
                long inPeriod = ChronoUnit.DAYS.between(mark, best.end().isBefore(last) ? best.end() : last) + 1;
                String note = "days".equals(period.type()) ? "This day is day " + (ChronoUnit.DAYS.between(best.start(), period.from()) + 1)
                        : "Covers " + inPeriod + " of the week's " + (ChronoUnit.DAYS.between(period.from(), last) + 1) + " days";
                out.add(new Streak(label + " · " + best.days() + (best.days() == 1 ? " day" : " days"), i == 0 ? "listen" : "male",
                        best.days(), best.start().format(DMY) + " → " + best.end().format(DMY), note, 0, 0, round1(marker)));
            }
            return new Streaks(true, out, List.of(), List.of());
        }
        double total = period.days();
        Span listen = longestInside(daily, period.from(), last, TimeframeDetailService::played);
        Span male = longestInside(daily, period.from(), last, TimeframeDetailService::maleWon);
        Span[] spans = {listen, male};
        for (int i = 0; i < 2; i++) {
            Span s = spans[i];
            String label = i == 0 ? "Listening streak" : "Male-won streak";
            String kind = i == 0 ? "listen" : "male";
            if (s == null) {
                out.add(new Streak(label, kind, 0, null, "None in this period", 0, 0, null));
                continue;
            }
            java.util.function.BiPredicate<Map<LocalDate, long[]>, LocalDate> ok = i == 0 ? TimeframeDetailService::played : TimeframeDetailService::maleWon;
            String note = s.start().format(DateTimeFormatter.ofPattern("dd/MM")) + " → " + s.end().format(DateTimeFormatter.ofPattern("dd/MM"));
            if (s.end().equals(last) && ok.test(daily, last.plusDays(1))) note += ", kept going after";
            else if (s.end().equals(last) && last.equals(period.to())) note += ", unbroken at period end";
            double left = ChronoUnit.DAYS.between(period.from(), s.start()) * 100.0 / total;
            out.add(new Streak(label, kind, s.days(), s.start().format(DMY) + " → " + s.end().format(DMY), note,
                    round1(left), round1(s.days() * 100.0 / total), null));
        }
        List<Tick> female = new ArrayList<>(), silent = new ArrayList<>();
        for (LocalDate d = period.from(); !d.isAfter(last); d = d.plusDays(1)) {
            double left = round1(ChronoUnit.DAYS.between(period.from(), d) * 100.0 / total);
            long[] v = daily.get(d);
            if (v == null || v[0] == 0) silent.add(new Tick(left, "silent", d.format(DMY) + " · no plays"));
            else if (v[2] > v[1]) female.add(new Tick(left, "female", d.format(DMY) + " · female won"));
        }
        List<Tick> ticks = new ArrayList<>();
        if (female.size() <= 40) ticks.addAll(female);
        if (silent.size() <= 40) ticks.addAll(silent);
        List<String> axis = new ArrayList<>();
        DateTimeFormatter f = switch (period.type()) {
            case "decades" -> DateTimeFormatter.ofPattern("yyyy");
            case "months" -> DateTimeFormatter.ofPattern("dd/MM");
            default -> DateTimeFormatter.ofPattern("MMM", Locale.ENGLISH);
        };
        for (int i = 0; i < 5; i++) axis.add(period.from().plusDays(Math.round((period.days() - 1) * i / 4.0)).format(f));
        return new Streaks(false, out, ticks, axis);
    }

    // ── Sessions and runs ──

    /** Sessions that start inside the period; edge plays only extend a session that began inside. */
    static List<Session> sessions(List<P> all, TimeframePeriod period) {
        List<Session> out = new ArrayList<>();
        List<P> current = new ArrayList<>();
        for (P p : all) {
            if (!current.isEmpty() && ChronoUnit.MINUTES.between(current.get(current.size() - 1).at, p.at) > SESSION_GAP_MINUTES) {
                close(current, period, out);
                current = new ArrayList<>();
            }
            current.add(p);
        }
        close(current, period, out);
        return out;
    }

    private static void close(List<P> plays, TimeframePeriod period, List<Session> out) {
        if (plays.isEmpty() || !period.contains(plays.get(0).day())) return;
        out.add(new Session(plays.get(0).at, plays.get(plays.size() - 1).at, plays));
    }

    private record RunData(int artist, List<P> plays) {}

    private static List<RunData> runs(List<Session> sessions) {
        List<RunData> out = new ArrayList<>();
        for (Session s : sessions) {
            List<P> current = new ArrayList<>();
            for (P p : s.plays) {
                if (!current.isEmpty() && current.get(0).artist != p.artist) {
                    if (current.size() >= RUN_MIN) out.add(new RunData(current.get(0).artist, current));
                    current = new ArrayList<>();
                }
                current.add(p);
            }
            if (current.size() >= RUN_MIN) out.add(new RunData(current.get(0).artist, current));
        }
        out.sort(Comparator.comparingInt((RunData r) -> -r.plays.size()));
        return out;
    }

    private Sessions sessionCard(List<Session> sessions, TimeframePeriod period, int daysPlayed) {
        if (sessions.isEmpty()) return null;
        String type = period.type();
        Session longest = sessions.stream().max(Comparator.comparingLong(Session::minutes).thenComparingInt(s -> s.plays.size())).orElseThrow();
        boolean oneDay = "days".equals(type);
        String longestNote = (oneDay ? "" : longest.start.toLocalDate().format(DMY) + " ") + longest.start.format(HM) + " → "
                + (longest.end.toLocalDate().equals(longest.start.toLocalDate()) ? "" : longest.end.toLocalDate().format(DateTimeFormatter.ofPattern("dd/MM")) + " ")
                + longest.end.format(HM) + " · " + longest.plays.size() + " plays";
        int listed = switch (type) {
            case "days" -> sessions.size();
            case "weeks" -> 5;
            case "months", "seasons" -> 3;
            default -> 0;
        };
        List<Session> shown = oneDay ? sessions : sessions.stream()
                .sorted(Comparator.comparingLong(Session::minutes).reversed().thenComparingInt(s -> -s.plays.size())).limit(listed).toList();
        long maxMinutes = shown.stream().mapToLong(Session::minutes).max().orElse(0);
        List<SessionRow> rows = new ArrayList<>();
        for (Session s : shown) {
            String range = (oneDay ? "" : s.start.toLocalDate().format(DateTimeFormatter.ofPattern("dd/MM")) + " ") + s.start.format(HM) + " – " + s.end.format(HM);
            rows.add(new SessionRow(range, s.plays.size(), duration(s.minutes()), maxMinutes == 0 ? 3 : (int) Math.max(3, Math.round(s.minutes() * 100.0 / maxMinutes)),
                    oneDay ? null : TimeframePeriod.of("days", s.start.toLocalDate()).href()));
        }
        List<RunData> runData = runs(sessions);
        List<RunData> runShown = "days".equals(type) || "weeks".equals(type) ? runData.stream().limit(10).toList() : runData.stream().limit(1).toList();
        Map<Integer, Object[]> names = artistInfo(runShown.stream().map(RunData::artist).toList());
        List<Run> runs = new ArrayList<>();
        for (RunData r : runShown) {
            P first = r.plays.get(0), lastPlay = r.plays.get(r.plays.size() - 1);
            String album = wholeAlbum(r);
            String when = (oneDay ? "" : first.at.toLocalDate().format(DMY) + " · ") + first.at.format(HM) + " – " + lastPlay.at.format(HM);
            String title = String.valueOf(names.getOrDefault(r.artist, new Object[]{"Unknown"})[0]);
            runs.add(new Run(album != null ? album + " · " + title : title,
                    (album != null ? "whole album · " : "") + r.plays.size() + " in a row · " + when, r.plays.size(),
                    oneDay ? "/artists/" + r.artist : TimeframePeriod.of("days", first.day()).href(),
                    album != null ? image("/albums/" + first.album) : image("/artists/" + r.artist)));
        }
        return new Sessions(fmt(sessions.size()), daysPlayed == 0 ? "-" : String.format(Locale.US, "%.1f a day", sessions.size() / (double) daysPlayed),
                duration(longest.minutes()), longestNote, oneDay ? null : TimeframePeriod.of("days", longest.start.toLocalDate()).href(), rows, runs);
    }

    /** Album name when a run plays every song of one album, null otherwise. */
    private String wholeAlbum(RunData r) {
        Integer album = r.plays.get(0).album;
        if (album == null || r.plays.stream().anyMatch(p -> !album.equals(p.album))) return null;
        long distinct = r.plays.stream().map(P::song).distinct().count();
        Integer songs = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM Song WHERE album_id = ?", Integer.class, album);
        if (songs == null || songs < 3 || distinct < songs) return null;
        return jdbcTemplate.queryForObject("SELECT name FROM Album WHERE id = ?", String.class, album);
    }

    // ── Top lists ──

    private List<TopColumn> tops(List<P> rows, Map<Integer, Object[]> artistNames, List<TopLists.ListLinks> links) {
        Map<Integer, String[]> albumNames = new HashMap<>(), songNames = new HashMap<>();
        Set<Integer> albumIds = rows.stream().map(P::album).filter(java.util.Objects::nonNull).collect(Collectors.toSet());
        Set<Integer> songIds = rows.stream().map(P::song).collect(Collectors.toSet());
        if (!albumIds.isEmpty()) {
            jdbcTemplate.query("SELECT al.id, al.name, ar.name AS artist FROM Album al JOIN Artist ar ON ar.id = al.artist_id", (RowCallbackHandler) rs -> {
                if (albumIds.contains(rs.getInt("id"))) albumNames.put(rs.getInt("id"), new String[]{rs.getString("name"), rs.getString("artist")});
            });
        }
        if (!songIds.isEmpty()) {
            jdbcTemplate.query("SELECT s.id, s.name, ar.name AS artist FROM Song s JOIN Artist ar ON ar.id = s.artist_id", (RowCallbackHandler) rs -> {
                if (songIds.contains(rs.getInt("id"))) songNames.put(rs.getInt("id"), new String[]{rs.getString("name"), rs.getString("artist")});
            });
        }
        // Linked versions share one row (under their most played version) with "Combine linked songs" on
        java.util.function.IntUnaryOperator songKey = library.util.LinkedSongSql.songKeys(jdbcTemplate, combineLinkedSongs());
        Map<Integer, Long> songPlays = rows.stream().collect(Collectors.groupingBy(P::song, Collectors.counting()));
        Map<Integer, Integer> versionByKey = new HashMap<>();
        songPlays.forEach((song, n) -> versionByKey.merge(songKey.applyAsInt(song), song,
                (a, b) -> songPlays.get(b) > songPlays.get(a) || (songPlays.get(b).equals(songPlays.get(a)) && b < a) ? b : a));
        // Rows come in play order, so ties keep the first played on top
        Map<Integer, long[]> byArtist = TopLists.totals(), byAlbum = TopLists.totals(), bySong = TopLists.totals();
        for (P p : rows) {
            TopLists.add(byArtist, p.artist, 1, p.artistGender);
            TopLists.add(byAlbum, p.album, 1, p.artistGender);
            TopLists.add(bySong, versionByKey.get(songKey.applyAsInt(p.song)), 1, p.gender);
        }
        return List.of(
                TopLists.column("Artists", byArtist, id -> new String[]{String.valueOf(artistNames.getOrDefault(id, new Object[]{"Unknown"})[0]), null}, "/artists/", links.get(0)),
                TopLists.column("Albums", byAlbum, id -> albumNames.getOrDefault(id, new String[]{"Unknown", null}), "/albums/", links.get(1)),
                TopLists.column("Songs", bySong, id -> songNames.getOrDefault(id, new String[]{"Unknown", null}), "/songs/", links.get(2)));
    }

    // ── Number ones ──

    /**
     * The most played album and song of each month of a year or each whole week of a month or season, or the yearly chart
     * #1s of each year of a decade next to its most played. Other period types have no strip.
     */
    private List<NumberOne> numberOnes(TimeframePeriod period, List<P> rows, LocalDate last) {
        String step = switch (period.type()) {
            case "years" -> "months";
            case "months", "seasons" -> "weeks";
            case "decades" -> "years";
            default -> null;
        };
        if (step == null) return List.of();
        List<TimeframePeriod> children = period.children(step).stream().filter(c -> !c.from().isAfter(last)).toList();
        return numberOnes(period, step, children, withDaysAround(period, rows, children));
    }

    /**
     * The seasonal chart #1s of the seasons a year names, with the most played of each; empty without any chart.
     */
    private List<NumberOne> seasonOnes(TimeframePeriod year, List<P> rows, LocalDate last) {
        // The year's own December opens the next year's Winter
        List<TimeframePeriod> seasons = year.children("seasons").stream()
                .filter(c -> year.contains(c.to()) && !c.from().isAfter(last)).toList();
        List<NumberOne> out = numberOnes(year, "seasons", seasons, withDaysAround(year, rows, seasons));
        return out.stream().allMatch(o -> o.chartHref() == null) ? List.of() : out;
    }

    /** The period's plays plus those of the days its first and last slice have outside it (a cut week, Winter's December). */
    private List<P> withDaysAround(TimeframePeriod period, List<P> rows, List<TimeframePeriod> slices) {
        if (slices.isEmpty()) return rows;
        LocalDate from = slices.get(0).from(), to = slices.get(slices.size() - 1).to();
        List<P> out = new ArrayList<>();
        if (from.isBefore(period.from())) plays(from, period.from().minusDays(1)).stream().filter(p -> !p.edge).forEach(out::add);
        out.addAll(rows);
        if (to.isAfter(period.to())) plays(period.to().plusDays(1), to).stream().filter(p -> !p.edge).forEach(out::add);
        return out;
    }

    private List<NumberOne> numberOnes(TimeframePeriod period, String step, List<TimeframePeriod> children, List<P> rows) {
        // The chart each step has; months have none
        String chartType = switch (step) {
            case "weeks" -> "weekly";
            case "seasons" -> "seasonal";
            case "years" -> "yearly";
            default -> null;
        };
        boolean week = "weeks".equals(step);

        // Plays per slice; rows come in play order and ties keep the first played, as in the Top of lists. A linked
        // group counts as one song with "Combine linked songs" on, shown as its most played version in that slice.
        java.util.function.IntUnaryOperator songKey = library.util.LinkedSongSql.songKeys(jdbcTemplate, combineLinkedSongs());
        Map<LocalDate, String> slices = new HashMap<>();
        Map<String, Map<Integer, Long>> albumPlays = new HashMap<>();
        Map<String, Long> slicePlays = new HashMap<>();
        Map<String, Map<Integer, Map<Integer, Long>>> songPlays = new HashMap<>();
        for (P p : rows) {
            String k = slices.computeIfAbsent(p.day(), d -> TimeframePeriod.of(step, d).key());
            slicePlays.merge(k, 1L, Long::sum);
            if (p.album != null) albumPlays.computeIfAbsent(k, x -> new LinkedHashMap<>()).merge(p.album, 1L, Long::sum);
            songPlays.computeIfAbsent(k, x -> new LinkedHashMap<>()).computeIfAbsent(songKey.applyAsInt(p.song), x -> new LinkedHashMap<>())
                    .merge(p.song, 1L, Long::sum);
        }
        Map<String, long[]> topAlbum = new HashMap<>(), topSong = new HashMap<>();
        for (TimeframePeriod c : children) {
            long[] album = best(albumPlays.getOrDefault(c.key(), Map.of()));
            if (album != null) topAlbum.put(c.key(), album);
            long[] song = null;
            for (Map<Integer, Long> versions : songPlays.getOrDefault(c.key(), Map.of()).values()) {
                long total = versions.values().stream().mapToLong(Long::longValue).sum();
                if (song == null || total > song[1]) song = new long[]{best(versions)[0], total};
            }
            if (song != null) topSong.put(c.key(), song);
        }

        // Chart #1s: {id, plays, finalized}, the lowest entry id on a shared #1. Plays come from the slice itself, since
        // hand-made seasonal and yearly charts store none (a linked group counts all its versions).
        Map<String, long[]> chartAlbum = new HashMap<>(), chartSong = new HashMap<>();
        if (chartType != null && !children.isEmpty()) {
            String keys = children.stream().map(c -> "'" + c.key() + "'").collect(Collectors.joining(","));
            jdbcTemplate.query("SELECT ch.chart_type AS t, ch.period_key AS k, ch.is_finalized AS fin, e.song_id AS sid,"
                    + " e.album_id AS alid FROM Chart ch JOIN ChartEntry e ON e.chart_id = ch.id AND e.position = 1"
                    + " WHERE ch.period_type = '" + chartType + "' AND ch.period_key IN (" + keys + ") ORDER BY e.id", (RowCallbackHandler) rs -> {
                        boolean album = "album".equals(rs.getString("t"));
                        int id = rs.getInt(album ? "alid" : "sid");
                        if (rs.wasNull()) return;
                        String k = rs.getString("k");
                        long plays = album ? albumPlays.getOrDefault(k, Map.of()).getOrDefault(id, 0L)
                                : songPlays.getOrDefault(k, Map.of()).getOrDefault(songKey.applyAsInt(id), Map.of()).values().stream()
                                        .mapToLong(Long::longValue).sum();
                        (album ? chartAlbum : chartSong).putIfAbsent(k, new long[]{id, plays, rs.getInt("fin")});
                    });
        }

        // The chart #1 is also the most played when it has as many plays: the chart breaks ties its own way and may show
        // another version of a linked song
        chartAlbum.forEach((k, v) -> topAlbum.computeIfPresent(k, (x, top) ->
                albumPlays.get(k).getOrDefault((int) v[0], 0L) == top[1] ? new long[]{v[0], top[1]} : top));
        chartSong.forEach((k, v) -> topSong.computeIfPresent(k, (x, top) ->
                songPlays.get(k).getOrDefault(songKey.applyAsInt((int) v[0]), Map.of()).values().stream().mapToLong(Long::longValue).sum() == top[1]
                        ? new long[]{v[0], top[1]} : top));

        Set<Integer> albumIds = new HashSet<>(), songIds = new HashSet<>();
        for (Map<String, long[]> m : List.of(topAlbum, chartAlbum)) m.values().forEach(v -> albumIds.add((int) v[0]));
        for (Map<String, long[]> m : List.of(topSong, chartSong)) m.values().forEach(v -> songIds.add((int) v[0]));
        Map<Integer, String[]> albums = itemInfo("Album", albumIds), songs = itemInfo("Song", songIds);

        List<NumberOne> out = new ArrayList<>();
        for (TimeframePeriod c : children) {
            Leader album = leader(topAlbum.get(c.key()), albums, "/albums/");
            Leader song = leader(topSong.get(c.key()), songs, "/songs/");
            if (week || chartType == null) {
                long n = slicePlays.getOrDefault(c.key(), 0L);
                out.add(new NumberOne(week ? c.from().format(DAY_MONTH_NAME) + " to " + c.to().format(DAY_MONTH_NAME) : c.shortName(period.type()),
                        c.href(), week ? fmt(n) + (n == 1 ? " play" : " plays") : null, null, false, album, song, null, null));
                continue;
            }
            long[] ca = chartAlbum.get(c.key()), cs = chartSong.get(c.key());
            boolean charted = ca != null || cs != null;
            boolean draft = (ca != null && ca[2] == 0) || (cs != null && cs[2] == 0);
            out.add(new NumberOne(c.shortName(period.type()), c.href(), null, charted ? "/charts/" + chartType + "/" + c.key() : null, draft,
                    leader(ca, albums, "/albums/"), leader(cs, songs, "/songs/"), album, song));
        }
        return out;
    }

    /** {id, plays} of the most played id; the first one wins a tie. */
    private static long[] best(Map<Integer, Long> plays) {
        long[] out = null;
        for (var e : plays.entrySet()) {
            if (out == null || e.getValue() > out[1]) out = new long[]{e.getKey(), e.getValue()};
        }
        return out;
    }

    /** {id: {name, artist, gender code}} of albums or songs; albums go by the artist's gender, songs by their override. */
    private Map<Integer, String[]> itemInfo(String table, Set<Integer> ids) {
        Map<Integer, String[]> out = new HashMap<>();
        if (ids.isEmpty()) return out;
        String gender = "Song".equals(table) ? "COALESCE(x.override_gender_id, ar.gender_id)" : "ar.gender_id";
        String in = ids.stream().map(String::valueOf).collect(Collectors.joining(","));
        jdbcTemplate.query("SELECT x.id, x.name, ar.name AS artist, gn.name AS gname FROM " + table + " x"
                + " JOIN Artist ar ON ar.id = x.artist_id LEFT JOIN Gender gn ON gn.id = " + gender
                + " WHERE x.id IN (" + in + ")", (RowCallbackHandler) rs -> out.put(rs.getInt("id"), new String[]{
                rs.getString("name"), rs.getString("artist"), genderCode(CatalogDetailService.bucket(rs.getString("gname")))}));
        return out;
    }

    private static Leader leader(long[] top, Map<Integer, String[]> info, String hrefBase) {
        if (top == null) return null;
        int id = (int) top[0];
        String[] i = info.getOrDefault(id, new String[]{"Unknown", null, "o"});
        String img = "/songs/".equals(hrefBase) ? CoverUrls.songCover(id) : CoverUrls.album(id);
        return new Leader(id, i[0], i[1], fmt(top[1]), i[2], hrefBase + id, img);
    }

    /** "8 of 12 song #1s male · 9 of 12 album #1s male" over the chart #1s, "8 of 12 top songs male" when they go by plays. */
    private static String numberOnesNote(List<NumberOne> ones, boolean byPlays) {
        List<String> parts = new ArrayList<>();
        for (String kind : List.of("song", "album")) {
            List<Leader> leaders = ones.stream().map(o -> "song".equals(kind) ? o.song() : o.album()).filter(java.util.Objects::nonNull).toList();
            long male = leaders.stream().filter(l -> "m".equals(l.gender())).count();
            if (!leaders.isEmpty()) parts.add(male + " of " + leaders.size() + (byPlays ? " top " + kind + "s male" : " " + kind + " #1s male"));
        }
        return parts.isEmpty() ? null : String.join(" · ", parts);
    }

    // ── New vs known ──

    /**
     * The period's plays by what was new on their day: the artist, only the song, or neither. A linked group is one song
     * with "Combine linked songs" on, first played when its first version was; release dates stay per version.
     */
    private List<NewVsKnown.Part> newVsKnown(List<P> rows, java.util.function.IntUnaryOperator songKey) {
        Map<Integer, String> firstSong = new HashMap<>(), firstArtist = new HashMap<>(), released = new HashMap<>();
        java.util.function.BinaryOperator<String> earliest = (a, b) -> a.compareTo(b) <= 0 ? a : b;
        jdbcTemplate.query("SELECT f.song_id AS sid, s.artist_id AS aid, f.at, DATE(COALESCE(s.release_date, al.release_date)) AS released"
                + " FROM (SELECT song_id, MIN(play_date) AS at FROM Play WHERE song_id IS NOT NULL GROUP BY song_id) f"
                + " JOIN Song s ON s.id = f.song_id LEFT JOIN Album al ON al.id = s.album_id", (RowCallbackHandler) rs -> {
                    String at = rs.getString("at");
                    if (at == null) return;
                    firstSong.merge(songKey.applyAsInt(rs.getInt("sid")), at, earliest);
                    firstArtist.merge(rs.getInt("aid"), at, earliest);
                    released.put(rs.getInt("sid"), rs.getString("released"));
                });
        long[] plays = new long[3];
        for (P p : rows) {
            plays[NewVsKnown.kind(p.day(), firstSong.get(songKey.applyAsInt(p.song)), firstArtist.get(p.artist), released.get(p.song))]++;
        }
        return NewVsKnown.parts(plays);
    }

    // ── Discoveries, comebacks, farewells ──

    private Discoveries discoveries(TimeframePeriod period, List<P> rows, Map<Integer, String[]> life, Map<Integer, Long> inside,
                                    Map<Integer, Object[]> names, boolean inProgress) {
        boolean oneDay = "days".equals(period.type());
        List<Discovery> artists = new ArrayList<>();
        long[] byGender = new long[3], newBy = new long[3];
        for (var e : life.entrySet()) {
            LocalDateTime first = parse(e.getValue()[0]);
            if (!period.contains(first.toLocalDate())) continue;
            long in = inside.getOrDefault(e.getKey(), 0L), later = Long.parseLong(e.getValue()[4]);
            Object[] info = names.getOrDefault(e.getKey(), new Object[]{"Unknown", -1});
            int g = (int) info[1];
            if (g >= 0) byGender[g]++;
            newBy[g >= 0 ? g : 2]++;
            artists.add(new Discovery(String.valueOf(info[0]), genderCode(g), oneDay ? first.format(HM) : first.toLocalDate().format(DMY),
                    fmt(in), inProgress ? null : fmt(later), (int) Math.round(in * 100.0 / Math.max(1, in + later)),
                    fmt(in) + " plays inside · " + CatalogDetailService.pct2(in, in + later) + "% · " + fmt(later) + " since",
                    !inProgress && later < in * 0.25, "/artists/" + e.getKey(), image("/artists/" + e.getKey())));
        }
        artists.sort(Comparator.comparingLong((Discovery d) -> -Long.parseLong(d.plays().replace(",", ""))).thenComparing(Discovery::name));
        List<Discovery> songs = new ArrayList<>();
        if (oneDay || "weeks".equals(period.type())) {
            Map<Integer, Long> songPlays = rows.stream().collect(Collectors.groupingBy(P::song, Collectors.counting()));
            List<Object[]> firsts = jdbcTemplate.query("SELECT p.song_id AS sid, MIN(p.play_date) AS f, s.name AS sname, ar.name AS aname,"
                    + " gn.name AS gname FROM Play p JOIN Song s ON s.id = p.song_id JOIN Artist ar ON ar.id = s.artist_id"
                    + " LEFT JOIN Gender gn ON gn.id = COALESCE(s.override_gender_id, ar.gender_id)"
                    + " WHERE p.song_id IN (SELECT DISTINCT song_id FROM Play WHERE play_date >= ? AND play_date < ?)"
                    + " GROUP BY p.song_id HAVING MIN(p.play_date) >= ?",
                    (rs, i) -> new Object[]{rs.getInt("sid"), rs.getString("f"), rs.getString("sname"), rs.getString("aname"),
                            CatalogDetailService.bucket(rs.getString("gname"))},
                    period.from().toString(), period.to().plusDays(1).toString(), period.from().toString());
            for (Object[] f : firsts) {
                LocalDateTime at = parse((String) f[1]);
                long n = songPlays.getOrDefault((Integer) f[0], 0L);
                songs.add(new Discovery(f[2] + " · " + f[3], genderCode((int) f[4]), oneDay ? at.format(HM) : at.toLocalDate().format(DMY),
                        fmt(n), null, 100, null, false, "/songs/" + f[0], CoverUrls.songCover((Integer) f[0])));
            }
            songs.sort(Comparator.comparing(Discovery::first));
            if (songs.size() > 20) songs = songs.subList(0, 20);
        }
        String note = artists.size() + (artists.size() == 1 ? " artist" : " artists") + " first played"
                + (byGender[0] + byGender[1] + byGender[2] == 0 ? "" : " · " + byGender[0] + " male · " + byGender[1] + " female"
                + (byGender[2] > 0 ? " · " + byGender[2] + " other" : ""))
                + (songs.isEmpty() ? "" : " · " + songs.size() + (songs.size() == 1 ? " first-ever song" : " first-ever songs"));
        return new Discoveries(note, !inProgress, artists.size() > TOP_SIZE ? artists.subList(0, TOP_SIZE) : artists, songs, newBy);
    }

    /**
     * Something played in the period: its last play before it, its first play inside, plays inside and gender bucket.
     * An album goes by its full listens instead of its plays.
     */
    private record Return(int id, LocalDateTime before, LocalDateTime back, long plays, int gender) {
        boolean isComeback(int years) {
            return !before.toLocalDate().plusYears(years).isAfter(back.toLocalDate());
        }

        long gap() {
            return ChronoUnit.DAYS.between(before.toLocalDate(), back.toLocalDate());
        }
    }

    private static Comebacks artistComebacks(TimeframePeriod period, Map<Integer, String[]> life, Map<Integer, Long> inside,
                                             Map<Integer, LocalDateTime> firstInside, Map<Integer, Object[]> names) {
        List<Return> returns = new ArrayList<>();
        for (var e : life.entrySet()) {
            String prev = e.getValue()[3];
            LocalDateTime back = firstInside.get(e.getKey());
            if (prev == null || back == null) continue;
            returns.add(new Return(e.getKey(), parse(prev), back, inside.getOrDefault(e.getKey(), 0L),
                    (int) names.getOrDefault(e.getKey(), new Object[]{"Unknown", -1})[1]));
        }
        return comebacks(period, returns, COMEBACK_YEARS, "away", "/artists/", ids -> id -> String.valueOf(names.getOrDefault(id, new Object[]{"Unknown"})[0]),
                id -> image("/artists/" + id));
    }

    /**
     * Albums heard in full after the configured years without a full listen, whatever was played of them in between: from
     * the last full listen before the period to the first one inside it, as artists and songs go by their plays.
     */
    private Comebacks albumComebacks(TimeframePeriod period, List<P> rows) {
        if (fullListenCalculator == null || appConfigService == null) return new Comebacks(null, List.of());
        Map<Integer, Long> inside = new HashMap<>();
        Map<Integer, Integer> genders = new HashMap<>();
        for (P p : rows) {
            if (p.album == null) continue;
            inside.merge(p.album, 1L, Long::sum);
            genders.put(p.album, p.artistGender);
        }
        int years = appConfigService.getAlbumComebackYears();
        List<Return> returns = new ArrayList<>();
        List<AlbumFullListenCalculator.PeriodPlay> plays = rows.stream()
                .map(p -> new AlbumFullListenCalculator.PeriodPlay(p.song, p.album, p.remix)).toList();
        fullListenCalculator.comebackListenTimes(plays, period.from(), period.to(), years).forEach((album, times) -> {
            LocalDateTime before = null;
            for (String time : times) {
                LocalDateTime at = parse(time);
                if (at.toLocalDate().isBefore(period.from())) {
                    before = at;
                    continue;
                }
                if (before != null) returns.add(new Return(album, before, at, inside.get(album), genders.get(album)));
                break;
            }
        });
        return comebacks(period, returns, years, "without a full listen", "/albums/", ids -> {
            Map<Integer, String[]> info = itemInfo("Album", ids);
            return id -> info.containsKey(id) ? info.get(id)[0] + " · " + info.get(id)[1] : "Unknown";
        }, CoverUrls::album);
    }

    /**
     * A linked group is one song with "Combine linked songs" on: away only while no version was played, and shown as the
     * version that brought it back.
     */
    private Comebacks songComebacks(TimeframePeriod period, List<P> rows, java.util.function.IntUnaryOperator songKey) {
        Map<Integer, P> firstInside = new HashMap<>();
        Map<Integer, Long> inside = new HashMap<>();
        for (P p : rows) {
            int k = songKey.applyAsInt(p.song);
            firstInside.putIfAbsent(k, p);
            inside.merge(k, 1L, Long::sum);
        }
        Map<Integer, String> lastBefore = new HashMap<>();
        jdbcTemplate.query("SELECT song_id AS sid, MAX(play_date) AS prev FROM Play WHERE song_id IS NOT NULL AND play_date < ? GROUP BY song_id",
                (RowCallbackHandler) rs -> {
                    int k = songKey.applyAsInt(rs.getInt("sid"));
                    if (firstInside.containsKey(k)) lastBefore.merge(k, rs.getString("prev"), (a, b) -> a.compareTo(b) >= 0 ? a : b);
                }, period.from().toString());
        List<Return> returns = new ArrayList<>();
        lastBefore.forEach((k, prev) -> {
            P first = firstInside.get(k);
            returns.add(new Return(first.song, parse(prev), first.at, inside.get(k), first.gender));
        });
        return comebacks(period, returns, COMEBACK_YEARS, "away", "/songs/", ids -> {
            Map<Integer, String[]> info = itemInfo("Song", ids);
            return id -> info.containsKey(id) ? info.get(id)[0] + " · " + info.get(id)[1] : "Unknown";
        }, CoverUrls::songCover);
    }

    /** {@code absence} says what was missing ("away"); {@code names} gets the listed ids and gives back the name of each. */
    private static Comebacks comebacks(TimeframePeriod period, List<Return> returns, int years, String absence, String hrefBase,
                                       Function<Set<Integer>, Function<Integer, String>> names, Function<Integer, String> image) {
        boolean oneDay = "days".equals(period.type());
        List<Return> found = returns.stream().filter(r -> r.isComeback(years))
                .sorted(Comparator.comparingLong(Return::gap).reversed().thenComparing(Return::plays, Comparator.reverseOrder())
                        .thenComparing(Return::id)).toList();
        if (found.isEmpty()) return new Comebacks(null, List.of());
        List<Return> listed = found.subList(0, Math.min(TOP_SIZE, found.size()));
        Function<Integer, String> name = names.apply(listed.stream().map(Return::id).collect(Collectors.toSet()));
        long maxGap = found.get(0).gap();
        List<Comeback> out = new ArrayList<>();
        for (Return r : listed) {
            out.add(new Comeback(name.apply(r.id), genderCode(r.gender),
                    "last " + r.before.toLocalDate().format(DMY) + " → back " + r.back.toLocalDate().format(DMY) + (oneDay ? " · " + r.back.format(HM) : ""),
                    String.format(Locale.US, "%.1f yrs", r.gap() / 365.25), (int) Math.max(4, Math.round(r.gap() * 60.0 / maxGap)), fmt(r.plays),
                    hrefBase + r.id, image.apply(r.id)));
        }
        String note = fmt(found.size()) + " back after " + years + (years == 1 ? "+ year " : "+ years ") + absence + " · "
                + fmt(found.stream().filter(r -> r.gender == 0).count()) + " male"
                + (found.size() > listed.size() ? " · longest " + listed.size() + " shown" : "");
        return new Comebacks(note, out);
    }

    private static List<Farewell> farewells(TimeframePeriod period, Map<Integer, String[]> life, Map<Integer, Object[]> names, LocalDate today) {
        List<Object[]> found = new ArrayList<>();
        for (var e : life.entrySet()) {
            LocalDate lastPlay = parse(e.getValue()[1]).toLocalDate();
            if (!period.contains(lastPlay) || ChronoUnit.DAYS.between(lastPlay, today) < 365) continue;
            found.add(new Object[]{e.getKey(), lastPlay, Long.parseLong(e.getValue()[2])});
        }
        found.sort(Comparator.comparingLong(o -> -(long) o[2]));
        List<Farewell> out = new ArrayList<>();
        for (Object[] o : found.subList(0, Math.min(30, found.size()))) {
            Object[] info = names.getOrDefault((int) o[0], new Object[]{"Unknown", -1});
            out.add(new Farewell(String.valueOf(info[0]), genderCode((int) info[1]), "last play " + ((LocalDate) o[1]).format(DMY),
                    fmt((long) o[2]), "/artists/" + o[0], image("/artists/" + o[0])));
        }
        return out;
    }

    // ── Peers ──

    /** Fills both ranked lists; returns {rank by plays, rank by male share} of the page's period (0 when it has no plays). */
    private static int[] peers(Map<String, long[]> totals, Map<String, TimeframePeriod> periods, String self,
                               List<PeerRow> byPlays, List<PeerRow> byMale) {
        List<Map.Entry<String, long[]>> sorted = totals.entrySet().stream().filter(e -> e.getValue()[0] > 0)
                .sorted(Comparator.comparingLong((Map.Entry<String, long[]> e) -> -e.getValue()[0]).thenComparing(Map.Entry::getKey)).toList();
        long max = sorted.isEmpty() ? 0 : sorted.get(0).getValue()[0];
        int[] ranks = new int[2];
        for (int i = 0; i < sorted.size(); i++) {
            var e = sorted.get(i);
            long[] v = e.getValue();
            int[] s = CatalogDetailService.shares(new long[]{v[1], v[2], v[0] - v[1] - v[2]});
            boolean me = e.getKey().equals(self);
            if (me) ranks[0] = i + 1;
            TimeframePeriod p = periods.get(e.getKey());
            byPlays.add(new PeerRow(i + 1, p.name(), p.href(), fmt(v[0]), v[1] * 100.0 / v[0], s[2], pct(v[0], max), me,
                    CatalogDetailService.pct2(v[1], v[0]), fmt(v[1])));
        }
        List<PeerRow> male = byPlays.stream().sorted(Comparator.comparingDouble(PeerRow::malePct).reversed().thenComparing(PeerRow::rank)).toList();
        for (int i = 0; i < male.size(); i++) {
            PeerRow r = male.get(i);
            if (r.self()) ranks[1] = i + 1;
            byMale.add(r.withRank(i + 1));
        }
        return ranks;
    }

    /** Long peer lists keep the top 50 and the rows around the page's own period, with a gap row (null href) between. */
    static List<PeerRow> trim(List<PeerRow> rows) {
        if (rows.size() <= 60) return rows;
        int self = -1;
        for (int i = 0; i < rows.size(); i++) if (rows.get(i).self()) self = i;
        List<PeerRow> out = new ArrayList<>(rows.subList(0, 50));
        if (self >= 50) {
            int from = Math.max(50, self - 5), to = Math.min(rows.size(), self + 6);
            if (from > 50) out.add(new PeerRow(0, "", null, "", 0, 0, 0, false, "", ""));
            out.addAll(rows.subList(from, to));
        }
        return out;
    }

    private static List<DateBar> sameDate(TimeframePeriod period, Map<LocalDate, long[]> daily) {
        String md = period.key().substring(5);
        List<Map.Entry<LocalDate, long[]>> days = daily.entrySet().stream()
                .filter(e -> e.getKey().toString().substring(5).equals(md) && e.getValue()[0] > 0).toList();
        long max = days.stream().mapToLong(e -> e.getValue()[0]).max().orElse(0);
        List<DateBar> out = new ArrayList<>();
        for (var e : days) {
            long[] v = e.getValue();
            int male = (int) Math.round(v[1] * 100.0 / v[0]);
            out.add(new DateBar("'" + String.valueOf(e.getKey().getYear()).substring(2), pct(v[0], max), male,
                    e.getKey().equals(period.from()), TimeframePeriod.of("days", e.getKey()).href(),
                    e.getKey().format(DMY) + ": " + fmt(v[0]) + " plays · " + fmt(v[1]) + " male · " + CatalogDetailService.pct2(v[1], v[0])
                            + "% · " + fmt(v[2]) + " female · " + CatalogDetailService.pct2(v[2], v[0]) + "%"));
        }
        return out;
    }

    // ── Hero ──

    /** Hero bars: the card's five gender-split totals (with the change against the comparison period), then new artists and releases. */
    private List<HeroBar> bars(TimeframePeriod period, long plays, long time, int artists, int albums, int songs, GenderSplit[] splits,
                               long[] newBy, long[] comp, long[] compDistinct, String compName, List<TopLists.ListLinks> links) {
        List<HeroBar> out = new ArrayList<>();
        out.add(delta("Artists", fmt(artists), artists, compDistinct[0], "", links.get(0).all(), TimeframeDetailService::fmt, splits[0]));
        out.add(delta("Albums", fmt(albums), albums, compDistinct[1], "", links.get(1).all(), TimeframeDetailService::fmt, splits[1]));
        out.add(delta("Songs", fmt(songs), songs, compDistinct[2], "", links.get(2).all(), TimeframeDetailService::fmt, splits[2]));
        out.add(delta("Plays", fmt(plays), plays, comp[0], comp[0] > 0 ? " vs " + compName : "", null, TimeframeDetailService::fmt, splits[3]));
        out.add(delta("Time listened", hours(time), time, comp[3], "", null, TimeframeDetailService::hours, splits[4]));
        long discovered = newBy[0] + newBy[1] + newBy[2];
        out.add(new HeroBar("New artists", fmt(discovered), "first play ever", "", discovered == 0 ? null : "#tf-discoveries",
                CatalogDetailService.split(newBy, TimeframeDetailService::fmt, null, null)));
        String released = "releaseDateMode=between&releaseDateFrom=" + period.from().format(DMY) + "&releaseDateTo="
                + period.to().format(DMY) + "&sortby=release_date&sortdir=asc&view=table";
        out.add(releaseBar("Album releases", releases(period, "SELECT g.name FROM Album a JOIN Artist ar ON ar.id = a.artist_id"
                + " LEFT JOIN Gender g ON g.id = ar.gender_id WHERE DATE(a.release_date) BETWEEN ? AND ?"), "/albums?" + released));
        out.add(releaseBar("Song releases", releases(period, "SELECT g.name FROM Song s JOIN Artist ar ON ar.id = s.artist_id"
                + " LEFT JOIN Album alb ON alb.id = s.album_id LEFT JOIN Gender g ON g.id = COALESCE(s.override_gender_id, ar.gender_id)"
                + " WHERE DATE(COALESCE(s.release_date, alb.release_date)) BETWEEN ? AND ?"), "/songs?" + released));
        return out;
    }

    /** Male, female and other counts of the catalog items whose release date falls inside the period. */
    private long[] releases(TimeframePeriod period, String sql) {
        long[] out = new long[3];
        jdbcTemplate.query(sql, rs -> {
            int g = CatalogDetailService.bucket(rs.getString(1));
            out[g < 0 ? 2 : g]++;
        }, period.from().toString(), period.to().toString());
        return out;
    }

    private static HeroBar releaseBar(String label, long[] by, String href) {
        long total = by[0] + by[1] + by[2];
        return new HeroBar(label, fmt(total), null, "", total == 0 ? null : href, CatalogDetailService.split(by, TimeframeDetailService::fmt, null, null));
    }

    /** Change against the comparison period: the difference ({@code f} formats it like the value) and its share. */
    private static HeroBar delta(String label, String value, long now, long before, String suffix, String href, Function<Long, String> f,
                                 GenderSplit split) {
        if (before <= 0) return new HeroBar(label, value, null, "", href, split);
        long diff = now - before;
        String text = (diff >= 0 ? "▲ " : "▼ ") + f.apply(Math.abs(diff)) + " · " + CatalogDetailService.pct2(Math.abs(diff), before) + "%" + suffix;
        return new HeroBar(label, value, text, diff >= 0 ? "up" : "down", href, split);
    }

    /**
     * The two standings in the hero: rank among its peers by plays and by male share. Everything else the old hero
     * chips said (in progress, who won, days played, the day's streak) already lives in the eyebrow, hero bars or cards.
     */
    private static List<Standing> standing(TimeframePeriod period, int[] ranks, int peerCount, long[] playsBy, boolean inProgress) {
        List<Standing> out = new ArrayList<>();
        String noun = period.plural();
        String topShare = peerCount > 50 && ranks[0] > 0 ? "top " + CatalogDetailService.pct2(ranks[0], peerCount) + "%" : null;
        if (ranks[0] > 0) {
            out.add(new Standing("#" + fmt(ranks[0]), "of " + fmt(peerCount) + " " + noun + " by plays" + (inProgress ? " so far" : ""),
                    topShare, ranks[0] <= 3));
        }
        long total = playsBy[0] + playsBy[1] + playsBy[2];
        if (ranks[1] > 0 && total > 0) {
            out.add(new Standing("#" + fmt(ranks[1]), "of " + fmt(peerCount) + " by male share",
                    fmt(playsBy[0]) + " male plays · " + CatalogDetailService.pct2(playsBy[0], total) + "%", ranks[1] <= 3));
        }
        return out;
    }

    /** The period's own song chart (#1 song, draft or final), shown as a link on the Top of card. */
    private ChartLink chartLink(TimeframePeriod period) {
        String chartType = switch (period.type()) {
            case "weeks" -> "weekly";
            case "seasons" -> "seasonal";
            case "years" -> "yearly";
            default -> null;
        };
        if (chartType == null) return null;
        List<Object[]> chart = jdbcTemplate.query("SELECT ch.is_finalized AS fin, s.name AS song FROM Chart ch"
                + " LEFT JOIN ChartEntry e ON e.chart_id = ch.id AND e.position = 1 LEFT JOIN Song s ON s.id = e.song_id"
                + " WHERE ch.chart_type = 'song' AND ch.period_type = ? AND ch.period_key = ?",
                (rs, i) -> new Object[]{rs.getInt("fin") == 1, rs.getString("song")}, chartType, period.key());
        if (chart.isEmpty()) return null;
        boolean draft = !"weekly".equals(chartType) && !(boolean) chart.get(0)[0];
        String song = (String) chart.get(0)[1];
        String text = (song == null ? capitalize(chartType) + " chart" : capitalize(chartType) + " chart #1 · " + song) + (draft ? " (draft)" : "");
        return new ChartLink(text, "/charts/" + chartType + "/" + period.key());
    }

    private static List<NavLink> partOf(TimeframePeriod period) {
        List<String> parents = switch (period.type()) {
            case "days" -> List.of("decades", "years", "seasons", "months", "weeks");
            case "weeks" -> List.of("decades", "years", "months");
            case "months" -> List.of("decades", "years", "seasons");
            case "seasons", "years" -> List.of("decades", "years");
            default -> List.of();
        };
        List<NavLink> out = new ArrayList<>();
        for (String t : parents) {
            if (t.equals(period.type())) continue;
            LocalDate anchor = "seasons".equals(period.type()) && "years".equals(t) ? period.to() : period.from();
            TimeframePeriod p = TimeframePeriod.of(t, anchor);
            out.add(new NavLink(p.name(), p.href()));
        }
        return out;
    }

    private static List<NavLink> contains(TimeframePeriod period, Map<LocalDate, long[]> daily, LocalDate today) {
        List<NavLink> out = new ArrayList<>();
        if ("days".equals(period.type())) {
            String md = period.key().substring(5);
            daily.keySet().stream().filter(d -> d.toString().substring(5).equals(md) && !d.equals(period.from()))
                    .sorted(Comparator.reverseOrder()).limit(5)
                    .forEach(d -> out.add(new NavLink(d.format(DMY), TimeframePeriod.of("days", d).href())));
            return out;
        }
        List<String> childTypes = switch (period.type()) {
            case "decades" -> List.of("years");
            case "years" -> List.of("seasons", "months");
            case "seasons" -> List.of("months");
            case "months" -> List.of("weeks");
            default -> List.of("days");
        };
        for (String t : childTypes) {
            for (TimeframePeriod c : period.children(t)) {
                if (c.from().isAfter(today)) break;
                if ("seasons".equals(t) && !c.key().startsWith(period.key())) continue;
                out.add(new NavLink(c.shortName(period.type()), c.href()));
            }
        }
        return out;
    }

    private static Rhythm rhythm(List<P> rows) {
        long[] hours = new long[24], week = new long[7], months = new long[12];
        for (P p : rows) {
            hours[p.at.getHour()]++;
            week[p.at.getDayOfWeek().getValue() - 1]++;
            months[p.at.getMonthValue() - 1]++;
        }
        return CatalogDetailService.rhythm(hours, week, months);
    }

    // ── Helpers ──

    private static long[] sum(Map<LocalDate, long[]> daily, LocalDate from, LocalDate to) {
        long[] out = new long[4];
        for (LocalDate d = from; !d.isAfter(to); d = d.plusDays(1)) {
            long[] v = daily.get(d);
            if (v == null) continue;
            for (int i = 0; i < 4; i++) out[i] += v[i];
        }
        return out;
    }

    private static List<Set<Integer>> sets() {
        return List.of(new HashSet<>(), new HashSet<>(), new HashSet<>());
    }

    private static long[] sizes(List<Set<Integer>> sets) {
        return new long[]{sets.get(0).size(), sets.get(1).size(), sets.get(2).size()};
    }

    static LocalDateTime parse(String playDate) {
        String s = playDate.length() >= 16 ? playDate.substring(0, 16) : playDate.substring(0, 10) + " 00:00";
        return LocalDateTime.parse(s.replace(' ', 'T'));
    }

    private static String sqlTime(LocalDateTime t) {
        return t.toLocalDate() + " " + t.toLocalTime().format(HM);
    }

    static String duration(long minutes) {
        if (minutes < 60) return minutes + "m";
        return minutes / 60 + "h" + (minutes % 60 == 0 ? "" : " " + minutes % 60 + "m");
    }

    /** Time tile value: minutes under an hour, whole hours with separators above. */
    static String hours(long seconds) {
        if (seconds < 3600) return seconds / 60 + "m";
        return fmt(Math.round(seconds / 3600.0)) + "h";
    }

    private static String genderCode(int bucket) {
        return TopLists.genderCode(bucket);
    }


    private static String capitalize(String s) {
        return s.substring(0, 1).toUpperCase(Locale.ROOT) + s.substring(1);
    }

    private static double round1(double v) {
        return Math.round(v * 10) / 10.0;
    }

    private static int pct(long v, long max) {
        return max == 0 ? 0 : (int) Math.max(v > 0 ? 2 : 0, Math.round(v * 100.0 / max));
    }

    private static String label(Dimension d, String key, Map<Dimension, Map<String, String>> names) {
        if (key == null) return "Not set";
        if (d.byName()) return key;
        return names.get(d).getOrDefault(key, "Unknown");
    }

    /** Thumbnail of an artist or album page; songs use {@link CoverUrls#songCover} (album art first). */
    static String image(String href) {
        return href + "/image?thumbnail=true";
    }

    private static String fmt(long n) {
        return String.format(Locale.US, "%,d", n);
    }

    private static String enc(String v) {
        return URLEncoder.encode(v, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
