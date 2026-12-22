package library.service;

import library.util.CoverUrls;
import library.util.MeasureColors;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.util.UriUtils;

import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Clock;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.Month;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.format.TextStyle;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.stream.Collectors;

/** Data-driven charts and ranked lists about male artists for the Playground "Male fun facts" tab. */
@Service
public class MaleFunFactsService {
    private static final int MALE = 2;
    private static final int FEMALE = 1;
    private static final int LIST_SIZE = 10;
    /** Rows of each "Where the men rule" list shown before its Show all button. */
    private static final int TERRITORY_SIZE = 12;
    private static final DateTimeFormatter DISPLAY_DATE = DateTimeFormatter.ofPattern("dd/MM/yyyy");
    private static final String GENDER = "COALESCE(s.override_gender_id, ar.gender_id)";
    private static final List<String> WEEKDAYS = List.of("Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday");
    private static final List<Integer> WEEKDAY_ORDER = List.of(1, 2, 3, 4, 5, 6, 0);
    /** Memorial timeline: the line's height and the label rows (px from the top), alternating above and below it. */
    private static final int MEMORIAL_LINE = 130;
    private static final int[] MEMORIAL_LEVELS = {0, 158, 46, 204, 92};
    /**
     * 13/02/2005 is the robertlover initial Last.fm load (about 9,600 plays stacked into a few minutes), so it is left out
     * of every fact here. Remove this exclusion once that day's play dates are repaired (see AGENTS.md, Known data issues).
     */
    static final String EXCLUDED_DAY = "2005-02-13";
    private static final String NOT_EXCLUDED = " AND p.play_date NOT LIKE '" + EXCLUDED_DAY + "%'";

    private final JdbcTemplate jdbcTemplate;
    private final Clock clock;

    @Autowired
    public MaleFunFactsService(JdbcTemplate jdbcTemplate) {
        this(jdbcTemplate, Clock.system(ZoneId.of("America/Mexico_City")));
    }

    public MaleFunFactsService(JdbcTemplate jdbcTemplate, Clock clock) {
        this.jdbcTemplate = jdbcTemplate;
        this.clock = clock;
    }

    /** @param year a listen year, or null for all time */
    public MaleFunFacts getFacts(Integer year) {
        String period = NOT_EXCLUDED + (year == null ? "" : " AND p.play_date >= '" + year + "-01-01' AND p.play_date < '" + (year + 1) + "-01-01'");
        List<MalePlay> plays = jdbcTemplate.query("""
                SELECT p.play_date, s.id AS song_id, s.artist_id, s.album_id, COALESCE(s.length_seconds, 0) AS length_seconds
                FROM Play p
                JOIN Song s ON s.id = p.song_id
                JOIN Artist ar ON ar.id = s.artist_id
                WHERE p.play_date IS NOT NULL AND\s""" + GENDER + " = " + MALE + period + " ORDER BY p.play_date, p.id",
                (rs, row) -> new MalePlay(rs.getString("play_date"), rs.getInt("song_id"), rs.getInt("artist_id"),
                        rs.getObject("album_id") == null ? null : rs.getInt("album_id"), rs.getLong("length_seconds")));
        Map<Integer, ArtistInfo> artists = new HashMap<>();
        jdbcTemplate.query("SELECT id, name, is_band, birth_date, death_date FROM Artist", rs -> {
            artists.put(rs.getInt("id"), new ArtistInfo(rs.getString("name"), rs.getInt("is_band") == 1,
                    rs.getString("birth_date"), rs.getString("death_date")));
        });
        Buckets buckets = buckets(year, period);
        LocalDate today = LocalDate.now(clock);

        Aggregates totals = aggregate(plays);
        Map<Integer, String[]> globalRange = year == null ? totals.ranges : globalArtistRanges();
        Function<Integer, String> artistName = id -> artists.containsKey(id) ? artists.get(id).name() : "Unknown artist";
        Function<Integer, String> artistImage = id -> "/artists/" + id + "/image?thumbnail=true";
        Function<Integer, String> artistHref = id -> "/artists/" + id;
        long malePlays = plays.size();

        List<Stat> stats = List.of(
                new Stat("Male plays", formatCount(malePlays), percent(malePlays, buckets.total) + " of all plays"),
                new Stat("Time with the men", formatDuration(totals.seconds), nonstop(totals.seconds)),
                new Stat("Men played", formatCount(totals.artistPlays.size()),
                        formatCount(totals.songPlays.size()) + " songs · " + formatCount(totals.albumPlays.size()) + " albums"));
        long groupPlays = sum(totals.artistPlays, id -> artists.containsKey(id) && artists.get(id).band());
        GenderSplit split = new GenderSplit(share(malePlays, buckets.total), share(buckets.female, buckets.total),
                share(buckets.total - malePlays - buckets.female, buckets.total), share(malePlays - groupPlays, malePlays),
                formatCount(malePlays - groupPlays), formatCount(groupPlays));

        Map<Integer, String> songNames = names("Song", totals.songPlays.keySet()), albumNames = names("Album", totals.albumPlays.keySet());
        List<TopList> top = List.of(
                new TopList("artists", "Top male artists", "artist", ranked(totals.artistPlays, artistName, artistHref, artistImage, id -> null)),
                new TopList("songs", "Top male songs", "cover", ranked(totals.songPlays, id -> songNames.getOrDefault(id, "Unknown song"),
                        id -> "/songs/" + id, CoverUrls::songCover, id -> artistName.apply(totals.songArtist.get(id)))),
                new TopList("albums", "Top male albums", "cover", ranked(totals.albumPlays, id -> albumNames.getOrDefault(id, "Unknown album"),
                        id -> "/albums/" + id, CoverUrls::album, id -> artistName.apply(totals.albumArtist.get(id)))));

        // Days, weeks and months the period covers, from its first recorded play to today (or the end of the selected year).
        String firstPlay = jdbcTemplate.queryForObject("SELECT MIN(p.play_date) FROM Play p WHERE p.play_date IS NOT NULL" + period, String.class);
        LocalDate from = firstPlay == null ? today : LocalDate.parse(firstPlay.substring(0, 10));
        LocalDate to = year == null || year >= today.getYear() ? today : LocalDate.of(year, 12, 31);
        long days = Math.max(1, ChronoUnit.DAYS.between(from, to) + 1);
        long weeks = Math.max(1, ChronoUnit.WEEKS.between(from.with(DayOfWeek.MONDAY), to.with(DayOfWeek.MONDAY)) + 1);
        long months = Math.max(1, ChronoUnit.MONTHS.between(from.withDayOfMonth(1), to.withDayOfMonth(1)) + 1);
        List<Coverage> coverage = List.of(
                coverage("days", "Days", "days", totals.artistDays.active, days, artistName, artistHref, artistImage),
                coverage("weeks", "Weeks", "weeks", totals.artistWeeks.active, weeks, artistName, artistHref, artistImage),
                coverage("months", "Months", "months", totals.artistMonths.active, months, artistName, artistHref, artistImage));
        List<Row> streaks = top(totals.bestStreaks.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, entry -> entry.getValue().days()))).stream().map(entry -> {
            Streak streak = totals.bestStreaks.get(entry.getKey());
            return new Row(artistName.apply(entry.getKey()), artistHref.apply(entry.getKey()), artistImage.apply(entry.getKey()),
                    display(streak.start()) + " to " + display(streak.end()), formatCount(streak.days()), streak.days(), 0);
        }).toList();

        String cutoff = today.minusYears(3).toString();
        List<Map.Entry<Integer, Long>> gone = top(filter(totals.artistPlays,
                id -> globalRange.containsKey(id) && globalRange.get(id)[1].compareTo(cutoff) < 0));
        double longestGone = gone.stream().mapToDouble(entry -> yearsSince(globalRange.get(entry.getKey())[1], today)).max().orElse(1);
        List<Row> missing = gone.stream().map(entry -> {
            double years = yearsSince(globalRange.get(entry.getKey())[1], today);
            return new Row(artistName.apply(entry.getKey()), artistHref.apply(entry.getKey()), artistImage.apply(entry.getKey()),
                    "Last played " + displayDay(globalRange.get(entry.getKey())[1]), String.format("%.1f yrs", years), entry.getValue(),
                    round(years / Math.max(longestGone, 0.1) * 100));
        }).toList();

        return new MaleFunFacts(year, stats, split, waffle(split), top, year == null ? "Male plays by year" : "Male plays by month",
                buckets.timeline, buckets.sharePath, buckets.timeline.size() * 10, timelineNotes(buckets.timeline, year),
                buckets.heatmap, buckets.heatNotes, months(buckets.monthsOfYear, split.male()), territories(period),
                year == null ? menOfTheYear(plays, totals, artistName, today.getYear()) : null, coverage, streaks,
                rides(totals, artistName, artistHref), chartFacts(year, artistName, artistImage), missing,
                memorials(totals.artistPlays, artists, artistHref));
    }

    /** The most played items, each bar relative to the first. */
    private static List<Row> ranked(Map<Integer, Long> counts, Function<Integer, String> name, Function<Integer, String> href,
                                    Function<Integer, String> image, Function<Integer, String> detail) {
        List<Map.Entry<Integer, Long>> entries = top(counts);
        double most = entries.isEmpty() ? 1 : Math.max(1, entries.getFirst().getValue());
        return entries.stream().map(entry -> new Row(name.apply(entry.getKey()), href.apply(entry.getKey()), image.apply(entry.getKey()),
                detail.apply(entry.getKey()), formatCount(entry.getValue()), entry.getValue(), round(entry.getValue() / most * 100))).toList();
    }

    /** Male share of plays per genre, language, ethnicity and country, the most male plays first (songs without a value go last). */
    private List<Territory> territories(String period) {
        List<TerritoryPlays> plays = jdbcTemplate.query("""
                SELECT COALESCE(s.override_genre_id, al.override_genre_id, ar.genre_id) AS genre_id,
                       COALESCE(s.override_language_id, al.override_language_id, ar.language_id) AS language_id,
                       COALESCE(s.override_ethnicity_id, ar.ethnicity_id) AS ethnicity_id, ar.country,
                       SUM(CASE WHEN\s""" + GENDER + " = " + MALE + " THEN sp.plays ELSE 0 END) AS male, SUM(sp.plays) AS total "
                + "FROM (SELECT p.song_id, COUNT(*) AS plays FROM Play p WHERE p.play_date IS NOT NULL" + period + " GROUP BY p.song_id) sp "
                + "JOIN Song s ON s.id = sp.song_id JOIN Artist ar ON ar.id = s.artist_id LEFT JOIN Album al ON al.id = s.album_id "
                + "GROUP BY 1, 2, 3, 4",
                (rs, row) -> new TerritoryPlays(rs.getInt("genre_id"), rs.getInt("language_id"), rs.getInt("ethnicity_id"),
                        rs.getString("country"), rs.getLong("male"), rs.getLong("total")));
        return List.of(
                territory("genre", "Genre", plays, TerritoryPlays::genreId, lookup("Genre"), id -> "/genres/" + id),
                territory("language", "Language", plays, TerritoryPlays::languageId, lookup("Language"), id -> "/languages/" + id),
                territory("ethnicity", "Ethnicity", plays, TerritoryPlays::ethnicityId, lookup("Ethnicity"), id -> "/ethnicities/" + id),
                territory("country", "Country", plays, TerritoryPlays::country, null,
                        name -> "/countries/" + UriUtils.encodePathSegment(name, StandardCharsets.UTF_8)));
    }

    /** @param names id to display name, or null when the key already is the name */
    private static <K> Territory territory(String key, String label, List<TerritoryPlays> plays, Function<TerritoryPlays, K> value,
                                           Map<K, String> names, Function<K, String> href) {
        Map<K, long[]> counts = new HashMap<>();
        long[] unknown = new long[2];
        for (TerritoryPlays row : plays) {
            K id = value.apply(row);
            boolean known = id != null && (names == null ? !id.toString().isBlank() : names.containsKey(id));
            long[] count = known ? counts.computeIfAbsent(id, k -> new long[2]) : unknown;
            count[0] += row.male();
            count[1] += row.total();
        }
        Function<K, String> name = id -> names == null ? id.toString() : names.get(id);
        List<Map.Entry<K, long[]>> ranked = counts.entrySet().stream()
                .sorted(Comparator.comparingLong((Map.Entry<K, long[]> entry) -> -entry.getValue()[0])
                        .thenComparing(entry -> -entry.getValue()[1]).thenComparing(entry -> name.apply(entry.getKey()))).toList();
        List<TerritoryRow> rows = new ArrayList<>();
        for (Map.Entry<K, long[]> entry : ranked) {
            rows.add(territoryRow(name.apply(entry.getKey()), href.apply(entry.getKey()), entry.getValue(),
                    MeasureColors.shade(key, rows.size(), ranked.size())));
        }
        if (unknown[1] > 0) rows.add(territoryRow("Unknown", null, unknown, MeasureColors.UNKNOWN));
        return new Territory(key, label, rows, TERRITORY_SIZE);
    }

    private static TerritoryRow territoryRow(String name, String href, long[] count, String color) {
        return new TerritoryRow(name, href, formatCount(count[0]), formatCount(count[1]), round(share(count[0], count[1])), color);
    }

    private Map<Integer, String> lookup(String table) {
        Map<Integer, String> names = new HashMap<>();
        jdbcTemplate.query("SELECT id, name FROM " + table, rs -> { names.put(rs.getInt("id"), rs.getString("name")); });
        return names;
    }

    /** All time only: the most played man of every year with plays, his runner-up, and the most played man first heard that year. */
    private ManOfTheYear menOfTheYear(List<MalePlay> plays, Aggregates totals, Function<Integer, String> artistName, int currentYear) {
        TreeMap<Integer, Map<Integer, Long>> byYear = new TreeMap<>();
        for (MalePlay play : plays) byYear.computeIfAbsent(yearOf(play.date()), key -> new HashMap<>()).merge(play.artistId(), 1L, Long::sum);
        if (byYear.isEmpty()) return null;

        TreeMap<Integer, List<Map.Entry<Integer, Long>>> ranked = new TreeMap<>();
        byYear.forEach((year, counts) -> ranked.put(year, top(counts)));
        Map<Integer, List<Integer>> titles = new HashMap<>();
        ranked.forEach((year, men) -> titles.computeIfAbsent(men.getFirst().getKey(), key -> new ArrayList<>()).add(year));
        Map<Integer, String> covers = mostPlayedCovers(titles.keySet(), totals);

        List<YearWinner> winners = ranked.entrySet().stream().map(entry -> {
            int year = entry.getKey();
            Map.Entry<Integer, Long> first = entry.getValue().getFirst();
            YearRival second = entry.getValue().size() < 2 ? null : rival(entry.getValue().get(1), artistName);
            // Everybody is new in the first year, so it has no newcomer.
            YearRival newcomer = year == ranked.firstKey() ? null : top(filter(byYear.get(year), id -> yearOf(totals.ranges.get(id)[0]) == year))
                    .stream().findFirst().map(man -> rival(man, artistName)).orElse(null);
            return new YearWinner(year, artistName.apply(first.getKey()), "/artists/" + first.getKey(), "/artists/" + first.getKey() + "/image?thumbnail=true",
                    covers.get(first.getKey()), formatCount(first.getValue()), second, newcomer, titles.get(first.getKey()).size() > 1);
        }).toList();
        String title = winners.size() + (winners.size() == 1 ? " year, " : " years, ") + titles.size() + (titles.size() == 1 ? " man" : " different men");
        return new ManOfTheYear(title, winners.getFirst().year(), winners, yearNotes(ranked, titles, artistName, currentYear));
    }

    private static YearRival rival(Map.Entry<Integer, Long> man, Function<Integer, String> artistName) {
        return new YearRival(artistName.apply(man.getKey()), "/artists/" + man.getKey(), formatCount(man.getValue()));
    }

    private static List<Highlight> yearNotes(TreeMap<Integer, List<Map.Entry<Integer, Long>>> ranked, Map<Integer, List<Integer>> titles,
                                             Function<Integer, String> artistName, int currentYear) {
        List<Highlight> notes = new ArrayList<>();
        int runMan = -1, runEnd = 0, runLength = 1, length = 0, previousMan = -1, previousYear = 0;
        int biggestYear = ranked.firstKey();
        for (int year : ranked.keySet()) {
            Map.Entry<Integer, Long> winner = ranked.get(year).getFirst();
            length = winner.getKey() == previousMan && year == previousYear + 1 ? length + 1 : 1;
            if (length > runLength) { runMan = winner.getKey(); runEnd = year; runLength = length; }
            if (winner.getValue() > ranked.get(biggestYear).getFirst().getValue()) biggestYear = year;
            previousMan = winner.getKey();
            previousYear = year;
        }
        if (runLength > 1) notes.add(new Highlight(runLength + " years", artistName.apply(runMan) + ", " + (runEnd - runLength + 1) + " to " + runEnd + " in a row"));
        // The most titles overall, unless they are exactly the run above.
        int longestRunMan = runMan, longestRun = runLength;
        titles.entrySet().stream().filter(entry -> entry.getValue().size() > 1 && !(entry.getKey() == longestRunMan && entry.getValue().size() == longestRun))
                .max(Comparator.comparingInt((Map.Entry<Integer, List<Integer>> entry) -> entry.getValue().size()).thenComparing(entry -> entry.getValue().getLast()))
                .ifPresent(entry -> notes.add(new Highlight(entry.getValue().size() + " years", artistName.apply(entry.getKey()) + ": "
                        + entry.getValue().stream().map(String::valueOf).collect(Collectors.joining(", ")))));
        List<Map.Entry<Integer, Long>> current = ranked.getOrDefault(currentYear, List.of());
        if (current.size() > 1) {
            long lead = current.getFirst().getValue() - current.get(1).getValue();
            notes.add(new Highlight(formatCount(lead) + (lead == 1 ? " play" : " plays"), "between " + artistName.apply(current.getFirst().getKey()) + " and "
                    + artistName.apply(current.get(1).getKey()) + " in " + currentYear + " so far"));
        }
        Map.Entry<Integer, Long> biggest = ranked.get(biggestYear).getFirst();
        notes.add(new Highlight(formatCount(biggest.getValue()), artistName.apply(biggest.getKey()) + " in " + biggestYear + ", the biggest year any man has had"));
        return notes;
    }

    /** Each man's most played album that has art, for the men without a photo. */
    private Map<Integer, String> mostPlayedCovers(Set<Integer> artistIds, Aggregates totals) {
        List<Integer> albums = totals.albumPlays.entrySet().stream().filter(entry -> artistIds.contains(totals.albumArtist.get(entry.getKey())))
                .sorted(Map.Entry.<Integer, Long>comparingByValue().reversed().thenComparing(Map.Entry::getKey)).map(Map.Entry::getKey).toList();
        if (albums.isEmpty()) return Map.of();
        Set<Integer> withArt = new HashSet<>(jdbcTemplate.queryForList("SELECT al.id FROM Album al WHERE al.id IN ("
                + String.join(",", Collections.nCopies(albums.size(), "?")) + ") AND " + CoverUrls.albumHasImageSql("al") + " = 1",
                Integer.class, albums.toArray()));
        Map<Integer, String> covers = new HashMap<>();
        for (int album : albums) if (withArt.contains(album)) covers.putIfAbsent(totals.albumArtist.get(album), CoverUrls.album(album));
        return covers;
    }

    private static int yearOf(String day) { return Integer.parseInt(day.substring(0, 4)); }

    private static Coverage coverage(String key, String label, String unit, Map<Integer, Long> active, long periodUnits,
                                     Function<Integer, String> name, Function<Integer, String> href, Function<Integer, String> image) {
        List<Row> rows = top(active).stream().map(entry -> new Row(name.apply(entry.getKey()), href.apply(entry.getKey()), image.apply(entry.getKey()),
                percent(entry.getValue(), periodUnits) + " of " + formatCount(periodUnits) + " " + unit, formatCount(entry.getValue()),
                entry.getValue(), round(share(entry.getValue(), periodUnits)))).toList();
        return new Coverage(key, label, label + " with at least one play, out of " + formatCount(periodUnits) + " " + unit + ".", rows);
    }

    private static List<String> waffle(GenderSplit split) {
        int male = (int) Math.round(split.male()), female = Math.min(100 - male, (int) Math.round(split.female()));
        List<String> squares = new ArrayList<>(100);
        for (int i = 0; i < 100; i++) squares.add(i < male ? "male" : i < male + female ? "female" : "other");
        return squares;
    }

    private static List<Highlight> timelineNotes(List<TimelineBar> bars, Integer year) {
        List<TimelineBar> played = bars.stream().filter(bar -> bar.total() > 0).toList();
        if (played.isEmpty()) return List.of();
        String unit = year == null ? "year" : "month";
        TimelineBar first = played.getFirst();
        TimelineBar most = played.stream().max(Comparator.comparingDouble(TimelineBar::share)).orElseThrow();
        TimelineBar least = played.stream().min(Comparator.comparingDouble(TimelineBar::share)).orElseThrow();
        TimelineBar busiest = played.stream().max(Comparator.comparingLong(TimelineBar::male)).orElseThrow();
        List<Highlight> notes = new ArrayList<>();
        notes.add(new Highlight(String.format("%.1f%%", first.share()), "in " + first.label() + ", where it starts"));
        notes.add(new Highlight(String.format("%.1f%%", most.share()), "in " + most.label() + ", the most male " + unit));
        if (least != first) notes.add(new Highlight(String.format("%.1f%%", least.share()), "in " + least.label() + ", the least male " + unit));
        notes.add(new Highlight(busiest.label(), "busiest " + unit + ", " + formatCount(busiest.male()) + " male plays"));
        return notes;
    }

    /** Month-of-year dots placed above or below the period's male share; dot size follows the month's play count. */
    private static List<MonthTile> months(List<long[]> months, double average) {
        if (months.isEmpty()) return List.of();
        double maxDelta = 0.5;
        long low = Long.MAX_VALUE, high = 0;
        for (long[] month : months) {
            if (month[0] == 0) continue;
            maxDelta = Math.max(maxDelta, Math.abs(share(month[1], month[0]) - average));
            low = Math.min(low, month[0]);
            high = Math.max(high, month[0]);
        }
        List<MonthTile> tiles = new ArrayList<>();
        for (int i = 0; i < months.size(); i++) {
            long[] month = months.get(i);
            double value = share(month[1], month[0]), delta = month[0] == 0 ? 0 : value - average;
            double size = high <= low ? 42 : 36 + (month[0] - low) * 14.0 / (high - low);
            tiles.add(new MonthTile(Month.of(i + 1).getDisplayName(TextStyle.FULL, Locale.ENGLISH), round(value), formatCount(month[0]),
                    round(delta), round(50 - delta / maxDelta * 40), Math.round(size), month[0] > 0 && delta >= 0));
        }
        return tiles;
    }

    private Buckets buckets(Integer year, String period) {
        TreeMap<String, long[]> timeline = new TreeMap<>();
        long[][][] cells = new long[7][24][3];
        long[][] months = new long[12][3];
        jdbcTemplate.query("SELECT strftime('%Y-%m', p.play_date) AS bucket, "
                + "CAST(strftime('%w', p.play_date) AS INTEGER) AS weekday, CAST(strftime('%H', p.play_date) AS INTEGER) AS hour, COUNT(*) AS total, "
                + "SUM(CASE WHEN " + GENDER + " = " + MALE + " THEN 1 ELSE 0 END) AS male, "
                + "SUM(CASE WHEN " + GENDER + " = " + FEMALE + " THEN 1 ELSE 0 END) AS female "
                + "FROM Play p LEFT JOIN Song s ON s.id = p.song_id LEFT JOIN Artist ar ON ar.id = s.artist_id "
                + "WHERE strftime('%H', p.play_date) IS NOT NULL" + period + " GROUP BY bucket, weekday, hour", rs -> {
            long[] values = {rs.getLong("total"), rs.getLong("male"), rs.getLong("female")};
            String bucket = rs.getString("bucket");
            long[] slot = timeline.computeIfAbsent(year == null ? bucket.substring(0, 4) : bucket.substring(5, 7), key -> new long[3]);
            long[] month = months[Integer.parseInt(bucket.substring(5, 7)) - 1];
            long[] cell = cells[rs.getInt("weekday")][rs.getInt("hour")];
            for (int i = 0; i < 3; i++) { slot[i] += values[i]; cell[i] += values[i]; month[i] += values[i]; }
        });
        Buckets result = new Buckets();
        // Month of year only adds something over the monthly timeline when looking at all time.
        if (year == null) Collections.addAll(result.monthsOfYear, months);
        timeline.values().forEach(values -> { result.total += values[0]; result.female += values[2]; });

        List<String> keys = new ArrayList<>();
        if (year != null) for (int month = 1; month <= 12; month++) keys.add(String.format("%02d", month));
        else if (!timeline.isEmpty()) {
            for (int value = Integer.parseInt(timeline.firstKey()); value <= Integer.parseInt(timeline.lastKey()); value++) keys.add(String.valueOf(value));
        }
        long timelineMax = timeline.values().stream().mapToLong(values -> values[0]).max().orElse(0);
        double low = 100, high = 0;
        for (long[] values : timeline.values()) if (values[0] > 0) { low = Math.min(low, share(values[1], values[0])); high = Math.max(high, share(values[1], values[0])); }
        // The share line uses its own scale (a little padding around the lowest and highest share) so small swings still read.
        double floor = Math.max(0, low - 5), ceiling = Math.min(100, high + 5);
        StringBuilder path = new StringBuilder();
        boolean drawing = false;
        for (int i = 0; i < keys.size(); i++) {
            long[] values = timeline.getOrDefault(keys.get(i), new long[3]);
            String label = year == null ? keys.get(i) : Month.of(Integer.parseInt(keys.get(i))).getDisplayName(TextStyle.SHORT, Locale.ENGLISH);
            double value = share(values[1], values[0]);
            double line = values[0] == 0 ? 0 : ceiling <= floor ? 50 : 10 + (value - floor) / (ceiling - floor) * 80;
            result.timeline.add(new TimelineBar(label, values[1], values[0], round(value), round(timelineMax == 0 ? 0 : values[0] * 100.0 / timelineMax), round(line)));
            if (values[0] == 0) { drawing = false; continue; }
            path.append(drawing ? " L " : (path.isEmpty() ? "M " : " M ")).append(i * 10 + 5).append(' ').append(round(100 - line));
            drawing = true;
        }
        result.sharePath = path.toString();

        long[][] hours = new long[24][2], weekdays = new long[7][2];
        for (int day = 0; day < 7; day++) for (int hour = 0; hour < 24; hour++) {
            hours[hour][0] += cells[day][hour][0]; hours[hour][1] += cells[day][hour][1];
            weekdays[day][0] += cells[day][hour][0]; weekdays[day][1] += cells[day][hour][1];
        }

        // Heatmap shades compare cells against each other; cells under a tenth of the average volume stay muted.
        double minVolume = Math.max(1, result.total / 168.0 / 10);
        double cellLow = 100, cellHigh = 0;
        for (long[][] day : cells) for (long[] cell : day) if (cell[0] >= minVolume) {
            cellLow = Math.min(cellLow, share(cell[1], cell[0])); cellHigh = Math.max(cellHigh, share(cell[1], cell[0]));
        }
        int mostMaleDay = -1, leastMaleDay = -1;
        for (int day : WEEKDAY_ORDER) {
            if (weekdays[day][0] == 0) continue;
            if (mostMaleDay < 0 || share(weekdays[day][1], weekdays[day][0]) > share(weekdays[mostMaleDay][1], weekdays[mostMaleDay][0])) mostMaleDay = day;
            if (leastMaleDay < 0 || share(weekdays[day][1], weekdays[day][0]) < share(weekdays[leastMaleDay][1], weekdays[leastMaleDay][0])) leastMaleDay = day;
        }
        for (int day : WEEKDAY_ORDER) {
            List<HeatCell> row = new ArrayList<>();
            for (int hour = 0; hour < 24; hour++) {
                long[] cell = cells[day][hour];
                double value = share(cell[1], cell[0]);
                int level = cell[0] < minVolume ? 0 : level(value, cellLow, cellHigh);
                row.add(new HeatCell(WEEKDAYS.get(day) + " " + String.format("%02d:00", hour) + ": " + String.format("%.1f", value)
                        + "% male of " + formatCount(cell[0]) + " plays", level));
            }
            String tone = day == mostMaleDay ? "high" : day == leastMaleDay ? "low" : "";
            result.heatmap.add(new HeatRow(WEEKDAYS.get(day).substring(0, 3), String.format("%.1f%%", share(weekdays[day][1], weekdays[day][0])), tone, row));
        }
        // The most male hour among hours with at least a quarter of an average hour's plays
        double busyHour = result.total / 24.0 / 4;
        int bestHour = -1;
        for (int hour = 0; hour < 24; hour++) {
            if (hours[hour][0] == 0 || hours[hour][0] < busyHour) continue;
            if (bestHour < 0 || share(hours[hour][1], hours[hour][0]) > share(hours[bestHour][1], hours[bestHour][0])) bestHour = hour;
        }
        if (bestHour >= 0) result.heatNotes.add(new Highlight(String.format("%02d:00", bestHour),
                "is your most male hour, " + percent(hours[bestHour][1], hours[bestHour][0])));
        if (mostMaleDay >= 0) result.heatNotes.add(new Highlight(WEEKDAYS.get(mostMaleDay),
                "is the most male day, " + percent(weekdays[mostMaleDay][1], weekdays[mostMaleDay][0])));
        if (leastMaleDay >= 0 && leastMaleDay != mostMaleDay) result.heatNotes.add(new Highlight(WEEKDAYS.get(leastMaleDay),
                "is the least male day, " + percent(weekdays[leastMaleDay][1], weekdays[leastMaleDay][0])));
        return result;
    }

    /** Longest first-to-latest play spans (artists with 10+ plays), shown as cards sized by plays. */
    private static List<Ride> rides(Aggregates totals, Function<Integer, String> artistName, Function<Integer, String> artistHref) {
        List<Map.Entry<Integer, String[]>> ranked = totals.ranges.entrySet().stream()
                .filter(entry -> totals.artistPlays.get(entry.getKey()) >= 10)
                .sorted(Comparator.comparingLong((Map.Entry<Integer, String[]> entry) -> spanDays(entry.getValue())).reversed()
                        .thenComparing(entry -> -totals.artistPlays.get(entry.getKey())))
                .limit(LIST_SIZE).toList();
        long most = ranked.stream().mapToLong(entry -> totals.artistPlays.get(entry.getKey())).max().orElse(1);
        return ranked.stream().map(entry -> {
            long plays = totals.artistPlays.get(entry.getKey());
            return new Ride(artistName.apply(entry.getKey()), artistHref.apply(entry.getKey()),
                    displayDay(entry.getValue()[0]), displayDay(entry.getValue()[1]), formatCount(plays),
                    String.format("%.1f", spanDays(entry.getValue()) / 365.25), Math.round(14 + Math.sqrt((double) plays / most) * 42));
        }).toList();
    }

    /**
     * Men who have died, the most played in the period, spaced evenly in order of death (a real time axis gets crushed by one
     * long-dead composer). Labels alternate above and below the line so neighbours never collide.
     */
    private static List<Memorial> memorials(Map<Integer, Long> artistPlays, Map<Integer, ArtistInfo> artists, Function<Integer, String> artistHref) {
        List<Map.Entry<Integer, Long>> ranked = top(filter(artistPlays, id -> artists.containsKey(id) && parseDay(artists.get(id).deathDate()) != null));
        if (ranked.isEmpty()) return List.of();
        List<Map.Entry<Integer, Long>> byDate = ranked.stream()
                .sorted(Comparator.comparing(entry -> parseDay(artists.get(entry.getKey()).deathDate()))).toList();
        long most = ranked.getFirst().getValue();
        List<Memorial> rows = new ArrayList<>();
        for (int i = 0; i < byDate.size(); i++) {
            int id = byDate.get(i).getKey();
            LocalDate died = parseDay(artists.get(id).deathDate());
            long size = Math.round(10 + Math.sqrt((double) byDate.get(i).getValue() / most) * 26);
            int label = MEMORIAL_LEVELS[i % MEMORIAL_LEVELS.length];
            boolean above = label < MEMORIAL_LINE;
            rows.add(new Memorial(artists.get(id).name(), artistHref.apply(id), display(died), String.valueOf(died.getYear()),
                    formatCount(byDate.get(i).getValue()), round((i + 0.5) * 100 / byDate.size()), size, MEMORIAL_LINE - size / 2.0, label,
                    above ? label + 34 : MEMORIAL_LINE, above ? MEMORIAL_LINE - label - 34 : label - MEMORIAL_LINE));
        }
        return rows;
    }

    private Aggregates aggregate(List<MalePlay> plays) {
        Aggregates result = new Aggregates();
        Map<Integer, Streak> currentStreaks = new HashMap<>();
        for (MalePlay play : plays) {
            result.seconds += play.lengthSeconds();
            result.artistPlays.merge(play.artistId(), 1L, Long::sum);
            result.songPlays.merge(play.songId(), 1L, Long::sum);
            result.songArtist.putIfAbsent(play.songId(), play.artistId());
            if (play.albumId() != null) {
                result.albumPlays.merge(play.albumId(), 1L, Long::sum);
                result.albumArtist.putIfAbsent(play.albumId(), play.artistId());
            }
            result.ranges.computeIfAbsent(play.artistId(), key -> new String[] {play.date(), play.date()})[1] = play.date();
            LocalDate date = LocalDate.parse(play.date().substring(0, 10));
            result.artistDays.add(play.artistId(), date);
            result.artistWeeks.add(play.artistId(), date.with(DayOfWeek.MONDAY));
            result.artistMonths.add(play.artistId(), date.withDayOfMonth(1));
            Streak streak = currentStreaks.get(play.artistId());
            if (streak == null || date.isAfter(streak.end().plusDays(1))) streak = new Streak(date, date, 1);
            else if (date.equals(streak.end().plusDays(1))) streak = new Streak(streak.start(), date, streak.days() + 1);
            currentStreaks.put(play.artistId(), streak);
            Streak longest = result.bestStreaks.get(play.artistId());
            if (longest == null || streak.days() > longest.days()) result.bestStreaks.put(play.artistId(), streak);
        }
        return result;
    }

    /** Male facts from the stored weekly charts (top 20 songs, top 10 albums), skipping the chart week that covers EXCLUDED_DAY. */
    private ChartFacts chartFacts(Integer year, Function<Integer, String> artistName, Function<Integer, String> artistImage) {
        String filter = " AND NOT (c.period_start_date <= '" + EXCLUDED_DAY + "' AND c.period_end_date >= '" + EXCLUDED_DAY + "')"
                + (year == null ? "" : " AND c.period_start_date >= '" + year + "-01-01' AND c.period_start_date < '" + (year + 1) + "-01-01'");
        List<ChartRow> songRows = jdbcTemplate.query("""
                SELECT c.period_start_date, c.period_end_date, e.position, e.song_id AS item_id, s.artist_id,
                       COALESCE(s.override_gender_id, ar.gender_id) AS gender
                FROM ChartEntry e
                JOIN Chart c ON c.id = e.chart_id
                JOIN Song s ON s.id = e.song_id
                JOIN Artist ar ON ar.id = s.artist_id
                WHERE c.period_type = 'weekly' AND c.chart_type = 'song'""" + filter + " ORDER BY c.period_start_date, e.position",
                MaleFunFactsService::chartRow);
        List<ChartRow> albumRows = jdbcTemplate.query("""
                SELECT c.period_start_date, c.period_end_date, e.position, e.album_id AS item_id, al.artist_id, ar.gender_id AS gender
                FROM ChartEntry e
                JOIN Chart c ON c.id = e.chart_id
                JOIN Album al ON al.id = e.album_id
                JOIN Artist ar ON ar.id = al.artist_id
                WHERE c.period_type = 'weekly' AND c.chart_type = 'album'""" + filter + " ORDER BY c.period_start_date, e.position",
                MaleFunFactsService::chartRow);
        List<ChartRow> maleSongs = songRows.stream().filter(row -> row.gender() == MALE).toList();
        List<ChartRow> maleAlbums = albumRows.stream().filter(row -> row.gender() == MALE).toList();
        Map<Integer, String> songNames = names("Song", maleSongs.stream().map(ChartRow::itemId).collect(Collectors.toSet()));
        Map<Integer, String> albumNames = names("Album", maleAlbums.stream().map(ChartRow::itemId).collect(Collectors.toSet()));
        Map<Integer, Integer> songArtist = new HashMap<>(), albumArtist = new HashMap<>();
        maleSongs.forEach(row -> songArtist.put(row.itemId(), row.artistId()));
        maleAlbums.forEach(row -> albumArtist.put(row.itemId(), row.artistId()));

        Map<Integer, Long> songNumberOnes = count(maleSongs, row -> row.position() == 1, ChartRow::itemId);
        Map<Integer, Long> artistNumberOnes = count(maleSongs, row -> row.position() == 1, ChartRow::artistId);
        Map<Integer, Long> songWeeks = count(maleSongs, row -> true, ChartRow::itemId);
        Map<Integer, Long> albumNumberOnes = count(maleAlbums, row -> row.position() == 1, ChartRow::itemId);
        Map<Integer, Long> albumWeeks = count(maleAlbums, row -> true, ChartRow::itemId);
        Map<Integer, Integer> peaks = new HashMap<>();
        maleSongs.forEach(row -> peaks.merge(row.itemId(), row.position(), Math::min));
        Map<Integer, Set<Integer>> artistSongs = new HashMap<>();
        maleSongs.forEach(row -> artistSongs.computeIfAbsent(row.artistId(), key -> new HashSet<>()).add(row.itemId()));
        Map<Integer, Long> artistChartWeeks = count(maleSongs, row -> true, ChartRow::artistId);

        // A #1 run continues while the same song tops consecutive chart weeks, whoever held the other weeks.
        Map<Integer, String[]> bestRuns = new HashMap<>();
        Map<Integer, Long> runLengths = new HashMap<>();
        Integer runSong = null;
        String runStart = null;
        long runLength = 0;
        for (ChartRow row : songRows) {
            if (row.position() != 1) continue;
            if (Integer.valueOf(row.itemId()).equals(runSong)) runLength++;
            else { runSong = row.itemId(); runStart = row.start(); runLength = 1; }
            if (row.gender() == MALE && runLength > runLengths.getOrDefault(row.itemId(), 0L)) {
                runLengths.put(row.itemId(), runLength);
                bestRuns.put(row.itemId(), new String[] {runStart, row.end()});
            }
        }

        long numberOneWeeks = songRows.stream().filter(row -> row.position() == 1).count();
        long albumNumberOneWeeks = albumRows.stream().filter(row -> row.position() == 1).count();
        long maleNumberOneWeeks = songNumberOnes.values().stream().mapToLong(Long::longValue).sum();
        long maleAlbumNumberOneWeeks = albumNumberOnes.values().stream().mapToLong(Long::longValue).sum();
        List<Gauge> gauges = List.of(
                new Gauge("Weeks with a male #1 song", formatCount(maleNumberOneWeeks), round(share(maleNumberOneWeeks, numberOneWeeks)),
                        percent(maleNumberOneWeeks, numberOneWeeks) + " of " + formatCount(numberOneWeeks) + " weeks"),
                new Gauge("Weeks with a male #1 album", formatCount(maleAlbumNumberOneWeeks), round(share(maleAlbumNumberOneWeeks, albumNumberOneWeeks)),
                        percent(maleAlbumNumberOneWeeks, albumNumberOneWeeks) + " of " + formatCount(albumNumberOneWeeks) + " weeks"),
                new Gauge("Male songs that hit #1", formatCount(songNumberOnes.size()), round(share(songNumberOnes.size(), songWeeks.size())),
                        "of " + formatCount(songWeeks.size()) + " male songs charted"),
                new Gauge("Male albums that hit #1", formatCount(albumNumberOnes.size()), round(share(albumNumberOnes.size(), albumWeeks.size())),
                        "of " + formatCount(albumWeeks.size()) + " male albums charted"));
        Function<Integer, String> songHref = id -> "/songs/" + id, albumHref = id -> "/albums/" + id, artistHref = id -> "/artists/" + id;
        Function<Integer, String> songName = id -> songNames.getOrDefault(id, "Unknown song");
        Function<Integer, String> albumName = id -> albumNames.getOrDefault(id, "Unknown album");

        List<Row> crowns = top(artistNumberOnes).stream().map(entry -> new Row(artistName.apply(entry.getKey()), artistHref.apply(entry.getKey()),
                artistImage.apply(entry.getKey()), formatCount(maleSongs.stream().filter(row -> row.position() == 1 && row.artistId() == entry.getKey())
                .map(ChartRow::itemId).distinct().count()) + " different #1 songs", formatCount(entry.getValue()), entry.getValue(), 0)).toList();
        List<Row> songCrowns = top(songNumberOnes).stream().map(entry -> new Row(songName.apply(entry.getKey()), songHref.apply(entry.getKey()),
                CoverUrls.songCover(entry.getKey()), artistName.apply(songArtist.get(entry.getKey())) + " · "
                + formatCount(songWeeks.get(entry.getKey())) + " weeks charted", formatCount(entry.getValue()), entry.getValue(), 0)).toList();
        List<Row> runs = top(runLengths).stream().map(entry -> new Row(songName.apply(entry.getKey()), songHref.apply(entry.getKey()),
                CoverUrls.songCover(entry.getKey()), artistName.apply(songArtist.get(entry.getKey())) + " · "
                + displayDay(bestRuns.get(entry.getKey())[0]) + " to " + displayDay(bestRuns.get(entry.getKey())[1]),
                formatCount(entry.getValue()), entry.getValue(), 0)).toList();

        Map<Integer, Long> songsPerArtist = artistSongs.entrySet().stream().collect(Collectors.toMap(Map.Entry::getKey, entry -> (long) entry.getValue().size()));
        List<Map.Entry<Integer, Long>> chartedArtists = top(songsPerArtist);
        double mostSongs = chartedArtists.isEmpty() ? 1 : chartedArtists.getFirst().getValue();
        double mostArtistWeeks = chartedArtists.stream().mapToLong(entry -> artistChartWeeks.get(entry.getKey())).max().orElse(1);
        List<Charted> charted = chartedArtists.stream().map(entry -> new Charted(artistName.apply(entry.getKey()), artistHref.apply(entry.getKey()),
                formatCount(entry.getValue()), formatCount(artistChartWeeks.get(entry.getKey())), round(entry.getValue() / mostSongs * 100),
                round(artistChartWeeks.get(entry.getKey()) / mostArtistWeeks * 100))).toList();

        List<Map.Entry<Integer, Long>> stayingSongs = top(songWeeks);
        double mostSongWeeks = stayingSongs.isEmpty() ? 1 : stayingSongs.getFirst().getValue();
        List<Row> staying = stayingSongs.stream().map(entry -> new Row(songName.apply(entry.getKey()), songHref.apply(entry.getKey()),
                CoverUrls.songCover(entry.getKey()), artistName.apply(songArtist.get(entry.getKey())) + " · peak #" + peaks.get(entry.getKey()),
                formatCount(entry.getValue()), peaks.get(entry.getKey()), round(entry.getValue() / mostSongWeeks * 100))).toList();

        List<Map.Entry<Integer, Long>> albumLives = top(albumWeeks);
        double mostAlbumWeeks = albumLives.isEmpty() ? 1 : albumLives.getFirst().getValue();
        List<AlbumLife> albums = albumLives.stream().map(entry -> {
            long tops = albumNumberOnes.getOrDefault(entry.getKey(), 0L);
            return new AlbumLife(albumName.apply(entry.getKey()), albumHref.apply(entry.getKey()),
                    artistName.apply(albumArtist.get(entry.getKey())), formatCount(tops), formatCount(entry.getValue()),
                    round(entry.getValue() / mostAlbumWeeks * 100), round(share(tops, entry.getValue())));
        }).toList();
        return new ChartFacts(gauges, crowns, songCrowns, runs, charted, staying, albums);
    }

    private static ChartRow chartRow(ResultSet rs, int row) throws SQLException {
        return new ChartRow(rs.getString("period_start_date"), rs.getString("period_end_date"), rs.getInt("position"),
                rs.getInt("item_id"), rs.getInt("artist_id"), rs.getInt("gender"));
    }

    private static Map<Integer, Long> count(List<ChartRow> rows, Predicate<ChartRow> keep, Function<ChartRow, Integer> key) {
        return rows.stream().filter(keep).collect(Collectors.groupingBy(key, Collectors.counting()));
    }

    private Map<Integer, String[]> globalArtistRanges() {
        Map<Integer, String[]> ranges = new HashMap<>();
        jdbcTemplate.query("""
                SELECT s.artist_id, MIN(p.play_date) AS first_play, MAX(p.play_date) AS last_play
                FROM Play p
                JOIN Song s ON s.id = p.song_id
                JOIN Artist ar ON ar.id = s.artist_id
                WHERE p.play_date IS NOT NULL AND\s""" + GENDER + " = " + MALE + NOT_EXCLUDED + " GROUP BY s.artist_id", rs -> {
            ranges.put(rs.getInt("artist_id"), new String[] {rs.getString("first_play"), rs.getString("last_play")});
        });
        return ranges;
    }

    private Map<Integer, String> names(String table, Collection<Integer> ids) {
        Map<Integer, String> names = new HashMap<>();
        List<Integer> list = new ArrayList<>(ids);
        for (int start = 0; start < list.size(); start += 500) {
            List<Integer> chunk = list.subList(start, Math.min(list.size(), start + 500));
            String placeholders = String.join(",", Collections.nCopies(chunk.size(), "?"));
            jdbcTemplate.query("SELECT id, name FROM " + table + " WHERE id IN (" + placeholders + ")",
                    rs -> { names.put(rs.getInt("id"), rs.getString("name")); }, chunk.toArray());
        }
        return names;
    }

    private static <K> List<Map.Entry<K, Long>> top(Map<K, Long> counts) {
        return counts.entrySet().stream()
                .sorted(Map.Entry.<K, Long>comparingByValue().reversed().thenComparing(entry -> String.valueOf(entry.getKey())))
                .limit(LIST_SIZE).toList();
    }

    private static Map<Integer, Long> filter(Map<Integer, Long> counts, Predicate<Integer> keep) {
        return counts.entrySet().stream().filter(entry -> keep.test(entry.getKey()))
                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    private static long sum(Map<Integer, Long> counts, Predicate<Integer> keep) {
        return counts.entrySet().stream().filter(entry -> keep.test(entry.getKey())).mapToLong(Map.Entry::getValue).sum();
    }

    private static long spanDays(String[] range) {
        return ChronoUnit.DAYS.between(LocalDate.parse(range[0].substring(0, 10)), LocalDate.parse(range[1].substring(0, 10)));
    }

    private static double yearsSince(String day, LocalDate today) {
        return ChronoUnit.DAYS.between(LocalDate.parse(day.substring(0, 10)), today) / 365.25;
    }

    /** Shade 1-5 for a male share relative to the lowest and highest shares in the same chart. */
    private static int level(double value, double low, double high) {
        return high <= low ? 3 : 1 + (int) Math.min(4, Math.max(0, Math.floor((value - low) / (high - low) * 5)));
    }

    /** A full yyyy-MM-dd date, or null for blanks and partial dates. */
    private static LocalDate parseDay(String value) {
        if (value == null || value.length() < 10) return null;
        try {
            return LocalDate.parse(value.substring(0, 10));
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    /** The listening time put in plain words: years, days or hours of nonstop music. */
    public static String nonstop(long seconds) {
        double days = seconds / 86400.0;
        if (days >= 365.25) return String.format("%.1f years of nonstop music", days / 365.25);
        if (days >= 1) return String.format("%.1f days of nonstop music", days);
        return String.format("%.1f hours of nonstop music", seconds / 3600.0);
    }

    private static double share(long part, long total) { return total == 0 ? 0 : part * 100.0 / total; }
    private static double round(double value) { return Math.round(value * 10) / 10.0; }
    private static String display(LocalDate date) { return date.format(DISPLAY_DATE); }
    private static String displayDay(String value) { return display(LocalDate.parse(value.substring(0, 10))); }
    private static String formatCount(long value) { return String.format("%,d", value); }
    private static String percent(long part, long total) { return String.format("%.1f%%", share(part, total)); }

    public static String formatDuration(long seconds) {
        if (seconds >= 86400) return (seconds / 86400) + "d " + (seconds % 86400 / 3600) + "h";
        if (seconds >= 3600) return (seconds / 3600) + "h " + (seconds % 3600 / 60) + "m";
        return (seconds / 60) + "m";
    }

    private record MalePlay(String date, int songId, int artistId, Integer albumId, long lengthSeconds) {}
    private record TerritoryPlays(int genreId, int languageId, int ethnicityId, String country, long male, long total) {}
    private record ChartRow(String start, String end, int position, int itemId, int artistId, int gender) {}
    private record ArtistInfo(String name, boolean band, String birthDate, String deathDate) {}
    private record Streak(LocalDate start, LocalDate end, long days) {}

    /** How many distinct buckets (days, weeks or months) each id has at least one play in. */
    private static final class Peaks {
        final Set<Long> seen = new HashSet<>();
        final Map<Integer, Long> active = new HashMap<>();

        void add(int id, LocalDate bucket) {
            if (seen.add(id * 100_000L + bucket.toEpochDay())) active.merge(id, 1L, Long::sum);
        }
    }

    private static final class Aggregates {
        long seconds;
        final Map<Integer, Long> artistPlays = new HashMap<>();
        final Map<Integer, Long> songPlays = new HashMap<>();
        final Map<Integer, Long> albumPlays = new HashMap<>();
        final Map<Integer, Integer> songArtist = new HashMap<>(), albumArtist = new HashMap<>();
        final Map<Integer, String[]> ranges = new HashMap<>();
        final Map<Integer, Streak> bestStreaks = new HashMap<>();
        final Peaks artistDays = new Peaks(), artistWeeks = new Peaks(), artistMonths = new Peaks();
    }

    private static final class Buckets {
        long total, female;
        String sharePath = "";
        final List<TimelineBar> timeline = new ArrayList<>();
        final List<HeatRow> heatmap = new ArrayList<>();
        final List<Highlight> heatNotes = new ArrayList<>();
        /** {total, male, female} per calendar month, all time only. */
        final List<long[]> monthsOfYear = new ArrayList<>();
    }

    public record Stat(String label, String value, String detail) {}
    /** One ranked item; count feeds unit charts (squares, peak position) and width is a 0-100 bar or meter. */
    public record Row(String name, String href, String imageUrl, String detail, String value, long count, double width) {}
    /** shape: "artist" for 2:3 portraits, "cover" for square album and song art. */
    public record TopList(String key, String title, String shape, List<Row> rows) {}
    /** A Days / Weeks / Months tab of the "always around" meters; each row's width is its share of the period. */
    public record Coverage(String key, String label, String foot, List<Row> rows) {}
    /** share is the male percentage, height the total volume against the busiest bar, lineBottom where the share line sits (0-100). */
    public record TimelineBar(String label, long male, long total, double share, double height, double lineBottom) {}
    public record Highlight(String value, String text) {}
    public record HeatCell(String label, int level) {}
    /** tone marks the most ("high") and least ("low") male weekday. */
    public record HeatRow(String label, String share, String tone, List<HeatCell> cells) {}
    /** delta is the share minus the period's male share; position is the dot's top in percent; size its diameter in px. */
    public record MonthTile(String label, double share, String plays, double delta, double position, long size, boolean above) {}
    /** One "Where the men rule" tab; rows after the first size stay folded behind Show all. */
    public record Territory(String key, String label, List<TerritoryRow> rows, int size) {}
    /** share is the male percentage, color the measure shade by rank; href is null for the Unknown row. */
    public record TerritoryRow(String name, String href, String male, String total, double share, String color) {}
    public record ManOfTheYear(String title, int since, List<YearWinner> years, List<Highlight> notes) {}
    /** coverUrl stands in when the man has no photo (null when none of his albums has art); repeat means more than one year on top. */
    public record YearWinner(int year, String name, String href, String imageUrl, String coverUrl, String plays, YearRival runnerUp,
                             YearRival newcomer, boolean repeat) {}
    public record YearRival(String name, String href, String plays) {}
    public record GenderSplit(double male, double female, double other, double solo, String soloPlays, String groupPlays) {}
    public record Ride(String name, String href, String since, String latest, String plays, String years, long size) {}
    /** x is the dot's left in percent; dotTop, labelTop, stemTop and stemHeight are px in a 250px-tall box. */
    public record Memorial(String name, String href, String died, String year, String plays, double x, long size, double dotTop,
                           int labelTop, int stemTop, int stemHeight) {}
    public record Gauge(String label, String value, double percent, String detail) {}
    public record Charted(String name, String href, String songs, String weeks, double songsWidth, double weeksWidth) {}
    public record AlbumLife(String name, String href, String artist, String numberOneWeeks, String chartWeeks,
                            double width, double numberOneShare) {}
    /** gauges: weeks with a male #1 song / album, then male songs / albums that hit #1. */
    public record ChartFacts(List<Gauge> gauges, List<Row> crowns, List<Row> songCrowns, List<Row> runs, List<Charted> charted, List<Row> staying, List<AlbumLife> albums) {}
    public record MaleFunFacts(Integer year, List<Stat> stats, GenderSplit split, List<String> waffle, List<TopList> top, String timelineTitle,
                               List<TimelineBar> timeline, String sharePath, int timelineWidth, List<Highlight> timelineNotes,
                               List<HeatRow> heatmap, List<Highlight> heatNotes, List<MonthTile> monthsOfYear, List<Territory> territories,
                               ManOfTheYear manOfTheYear, List<Coverage> coverage,
                               List<Row> streaks, List<Ride> rides, ChartFacts charts, List<Row> missing, List<Memorial> memorials) {}
}
