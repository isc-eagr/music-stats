package library.service;

import library.service.TimeframeDetailService.Leader;
import library.util.CoverUrls;
import library.util.MeasureColors;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * The cards of the Library page that go period by period: the days, weeks, months, seasons and years a value won, the
 * number ones per year and the artists, albums and songs first played each year.
 */
public final class CatalogPeriods {

    /** Rows of the "Months won by" list shown before the More button. */
    static final int WON_SHOWN = 5;
    private static final List<String> WON_TYPES = List.of("days", "weeks", "months", "seasons", "years");
    private static final DateTimeFormatter DMY = DateTimeFormatter.ofPattern("dd/MM/yyyy");
    private static final DateTimeFormatter MY = DateTimeFormatter.ofPattern("MMM yyyy", Locale.ENGLISH);

    /**
     * Periods of one type the item won: {@code total} counts the ones with plays, {@code rank} is its place among its
     * peers ("#1", "Tied #1", null when it won none) and {@code run} its longest streak of wins ("83 months", null without
     * one), with {@code ongoing} when that streak is still alive.
     */
    public record WonTile(String label, String won, String total, String share, int barPct, String rank, boolean top,
                          String run, String runRange, boolean ongoing) {}
    /** One year of the months won chart: {@code won} of its {@code months} with plays, and the share of its days won. */
    public record WonYear(String label, String href, int won, int months, String dayShare, String title) {}
    /** One value that won at least a month; {@code more} rows start hidden behind the More button. */
    public record WonRow(String name, String href, String won, String share, int barPct, String color, boolean self, boolean more) {}
    public record Won(List<WonTile> tiles, List<WonYear> years, List<WonRow> rows, int moreCount, String neverNote) {}

    /** A year's most played artist, album or song, with its bar in % of the best year of that column. */
    public record One(Leader top, int barPct) {}
    /**
     * A year's #1s, null where nothing was played. {@code streak} is how many calendar years in a row its artist was #1,
     * set on the newest of them; 0 on the others and without a streak.
     */
    public record YearOnes(String label, String href, One artist, One album, One song, int streak) {}
    /** Newest year first; the males are how many of each column's #1s are male ("14 of 21 male"). */
    public record NumberOnes(String artistMales, String albumMales, String songMales, List<YearOnes> years) {}

    /** One year's bar: heights in % of the best year, bottom to top male, other, female. */
    public record NewBar(String label, String value, int malePct, int otherPct, int femalePct, String href, String title) {}
    public record NewYears(String measure, String note, List<NewBar> bars) {}

    /** What one play total of a year is made of: an id's plays and when it was first played that year (ties go to the first). */
    static final class Tally {
        long plays;
        String first;

        void add(long n, String at) {
            plays += n;
            if (first == null || at.compareTo(first) < 0) first = at;
        }

        static <K> K top(Map<K, Tally> totals) {
            return totals.entrySet().stream().min(Comparator.comparingLong((Map.Entry<K, Tally> e) -> -e.getValue().plays)
                    .thenComparing(e -> e.getValue().first)).map(Map.Entry::getKey).orElse(null);
        }
    }

    /** One year's plays of the catalog: artists and albums by id, songs by their linked key and then by version. */
    static final class YearTally {
        final Map<Integer, Tally> artists = new HashMap<>(), albums = new HashMap<>(), songs = new HashMap<>();
        final Map<Integer, Map<Integer, Tally>> versions = new HashMap<>();

        void add(int artist, Integer album, int songKey, int song, long plays, String first) {
            artists.computeIfAbsent(artist, x -> new Tally()).add(plays, first);
            if (album != null) albums.computeIfAbsent(album, x -> new Tally()).add(plays, first);
            songs.computeIfAbsent(songKey, x -> new Tally()).add(plays, first);
            versions.computeIfAbsent(songKey, x -> new HashMap<>()).computeIfAbsent(song, x -> new Tally()).add(plays, first);
        }
    }

    /** Name, artist (null for artists) and gender bucket of a leader. */
    record Info(String name, String artist, int gender) {}

    private CatalogPeriods() {
    }

    // ── Periods won ──

    /**
     * {@code daily} holds every peer's plays per day. A tie goes to the lowest id
     * (or first name), and weeks are cut at the turn of the year, both as the Winning columns of the catalog lists count them.
     */
    static Won won(CatalogMeasure of, String key, Map<LocalDate, Map<String, Long>> daily, int peers, Function<String, String> name, LocalDate today) {
        if (daily.isEmpty()) return null;
        TreeMap<LocalDate, Map<String, Long>> days = new TreeMap<>(daily);
        Map<String, TreeMap<LocalDate, String>> winners = new HashMap<>();   // type -> first day of each period -> winner
        List<WonTile> tiles = new ArrayList<>();
        for (String type : WON_TYPES) {
            TreeMap<LocalDate, Map<String, Long>> totals = new TreeMap<>();
            days.forEach((d, plays) -> {
                Map<String, Long> t = totals.computeIfAbsent(start(type, d), x -> new HashMap<>());
                plays.forEach((k, n) -> t.merge(k, n, Long::sum));
            });
            TreeMap<LocalDate, String> won = new TreeMap<>();
            totals.forEach((d, plays) -> won.put(d, winner(plays)));
            winners.put(type, won);
            tiles.add(tile(type, key, won, today));
        }

        TreeMap<LocalDate, String> months = winners.get("months");
        Map<Integer, int[]> perYear = new TreeMap<>();   // {months won, months, days won, days}
        months.forEach((d, w) -> count(perYear, d, 0, w.equals(key)));
        winners.get("days").forEach((d, w) -> count(perYear, d, 2, w.equals(key)));
        List<WonYear> years = new ArrayList<>();
        for (int y = days.firstKey().getYear(); y <= days.lastKey().getYear(); y++) {
            int[] v = perYear.get(y);
            if (v == null) {
                years.add(new WonYear(shortYear(y), null, 0, 0, null, y + ": no plays"));
                continue;
            }
            String share = CatalogDetailService.pct2(v[2], v[3]) + "%";
            years.add(new WonYear(shortYear(y), "/years/" + y, v[0], v[1], share,
                    y + ": won " + v[0] + " of " + v[1] + (v[1] == 1 ? " month · " : " months · ") + fmt(v[2]) + " of " + fmt(v[3]) + " days · " + share));
        }

        Map<String, Long> monthsWon = months.values().stream().collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
        long winnersCount = monthsWon.size();
        monthsWon.putIfAbsent(key, 0L);   // the page's own value always has its row
        List<Map.Entry<String, Long>> ranked = monthsWon.entrySet().stream().sorted(Map.Entry.<String, Long>comparingByValue().reversed()
                .thenComparing(e -> name.apply(e.getKey()), String.CASE_INSENSITIVE_ORDER)).toList();
        long max = ranked.get(0).getValue();
        List<WonRow> rows = new ArrayList<>();
        for (int i = 0; i < ranked.size(); i++) {
            var e = ranked.get(i);
            boolean self = e.getKey().equals(key);
            rows.add(new WonRow(name.apply(e.getKey()), of.href(e.getKey()), fmt(e.getValue()),
                    CatalogDetailService.pct2(e.getValue(), months.size()) + "%", bar(e.getValue(), max),
                    color(of, name.apply(e.getKey()), i, ranked.size()), self, i >= WON_SHOWN && !self));
        }
        long never = peers - winnersCount;
        String noun = (never == 1 ? of.label() : of.plural()).toLowerCase(Locale.ROOT);
        return new Won(tiles, years, rows, (int) rows.stream().filter(WonRow::more).count(),
                never <= 0 ? null : fmt(never) + " " + noun + " never won a month");
    }

    /** Genders keep their blue / pink; the other measures shade their own colour (grey for release years). */
    private static String color(CatalogMeasure of, String name, int rank, int count) {
        if (of != CatalogMeasure.GENDER) return MeasureColors.shade(of.param(), rank, count);
        return switch (CatalogDetailService.bucket(name)) {
            case 0 -> "#60a5fa";
            case 1 -> "#f472b6";
            default -> MeasureColors.OTHER;
        };
    }

    private static void count(Map<Integer, int[]> perYear, LocalDate d, int slot, boolean won) {
        int[] v = perYear.computeIfAbsent(d.getYear(), x -> new int[4]);
        if (won) v[slot]++;
        v[slot + 1]++;
    }

    /** First day of the period a day belongs to; the first days of a year before its first Monday are a week of their own. */
    private static LocalDate start(String type, LocalDate d) {
        LocalDate from = TimeframePeriod.of(type, d).from();
        return "weeks".equals(type) && from.getYear() < d.getYear() ? LocalDate.of(d.getYear(), 1, 1) : from;
    }

    /** The value with the most plays; a tie goes to the lowest id, or the first name. */
    static String winner(Map<String, Long> plays) {
        return plays.entrySet().stream().min(Comparator.comparingLong((Map.Entry<String, Long> e) -> -e.getValue())
                .thenComparing(Map.Entry::getKey, CatalogPeriods::byId)).orElseThrow().getKey();
    }

    /** Ids as numbers, names as text. */
    private static int byId(String a, String b) {
        try {
            return Integer.compare(Integer.parseInt(a), Integer.parseInt(b));
        } catch (NumberFormatException e) {
            return a.compareTo(b);
        }
    }

    private static WonTile tile(String type, String key, TreeMap<LocalDate, String> won, LocalDate today) {
        Map<String, Long> counts = won.values().stream().collect(Collectors.groupingBy(Function.identity(), Collectors.counting()));
        long mine = counts.getOrDefault(key, 0L);
        long ahead = counts.values().stream().filter(n -> n > mine).count(), same = counts.values().stream().filter(n -> n == mine).count();
        String rank = mine == 0 ? null : (same > 1 ? "Tied #" : "#") + (ahead + 1);

        // Longest run of wins; a period without plays breaks it. Lengths count calendar periods, so the two halves of a
        // week cut at New Year are one week.
        TimeframePeriod runFrom = null, runTo = null, from = null, last = null;
        long best = 0;
        for (var e : won.entrySet()) {
            TimeframePeriod p = TimeframePeriod.of(type, e.getKey());
            boolean follows = last != null && (p.from().equals(last.from()) || p.from().equals(last.to().plusDays(1)));
            last = p;
            if (!e.getValue().equals(key)) {
                from = null;
                continue;
            }
            if (from == null || !follows) from = p;
            long length = length(type, from, p);
            if (length > best || (length == best && best > 0 && from.equals(runFrom))) {
                best = length;
                runFrom = from;
                runTo = p;
            }
        }
        String run = best == 0 ? null : fmt(best) + " " + (best == 1 ? type.substring(0, type.length() - 1) : type);
        // Still alive when it reaches the last period with plays and that period is the current one or the one before
        boolean ongoing = best > 0 && runTo.equals(last) && !runTo.next().to().isBefore(today);
        String range = best == 0 ? null : range(type, runFrom, runTo, ongoing);
        return new WonTile(type.substring(0, 1).toUpperCase(Locale.ROOT) + type.substring(1), fmt(mine), fmt(won.size()),
                CatalogDetailService.pct2(mine, won.size()) + "%", (int) Math.round(mine * 100.0 / won.size()), rank,
                rank != null && ahead < 3, run, range, ongoing);
    }

    private static long length(String type, TimeframePeriod from, TimeframePeriod to) {
        return switch (type) {
            case "days" -> ChronoUnit.DAYS.between(from.from(), to.from()) + 1;
            case "weeks" -> ChronoUnit.WEEKS.between(from.from(), to.from()) + 1;
            case "months" -> ChronoUnit.MONTHS.between(from.from(), to.from()) + 1;
            case "seasons" -> ChronoUnit.MONTHS.between(from.from(), to.from()) / 3 + 1;
            default -> ChronoUnit.YEARS.between(from.from(), to.from()) + 1;
        };
    }

    private static String range(String type, TimeframePeriod from, TimeframePeriod to, boolean ongoing) {
        String a = edge(type, from, from.from()), b = ongoing ? "now" : edge(type, to, to.to());
        return a.equals(b) ? a : a + " to " + b;
    }

    private static String edge(String type, TimeframePeriod p, LocalDate d) {
        return switch (type) {
            case "days", "weeks" -> d.format(DMY);
            case "months" -> d.format(MY);
            default -> p.name();
        };
    }

    // ── Number ones by year ──

    static NumberOnes numberOnes(Map<Integer, YearTally> years, Function<Integer, Info> artists, Function<Integer, Info> albums,
                                 Function<Integer, Info> songs) {
        TreeMap<Integer, Top[]> tops = new TreeMap<>(Comparator.reverseOrder());
        int[] male = new int[3], of = new int[3];
        long[] best = new long[3];
        years.forEach((y, t) -> {
            Integer artist = Tally.top(t.artists), album = Tally.top(t.albums), songKey = Tally.top(t.songs);
            Integer song = songKey == null ? null : Tally.top(t.versions.get(songKey));
            Top[] top = {artist == null ? null : new Top(leader(artist, t.artists.get(artist).plays, artists, "/artists/"), t.artists.get(artist).plays),
                    album == null ? null : new Top(leader(album, t.albums.get(album).plays, albums, "/albums/"), t.albums.get(album).plays),
                    song == null ? null : new Top(leader(song, t.songs.get(songKey).plays, songs, "/songs/"), t.songs.get(songKey).plays)};
            for (int i = 0; i < 3; i++) {
                if (top[i] == null) continue;
                of[i]++;
                if ("m".equals(top[i].leader.gender())) male[i]++;
                best[i] = Math.max(best[i], top[i].plays);
            }
            tops.put(y, top);
        });
        if (tops.isEmpty()) return null;
        List<YearOnes> out = new ArrayList<>();
        for (var e : tops.entrySet()) {
            int y = e.getKey(), first = y;
            Top[] top = e.getValue();
            if (!sameArtist(tops, y, y + 1)) while (sameArtist(tops, y, first - 1)) first--;
            out.add(new YearOnes(String.valueOf(y), "/years/" + y, one(top[0], best[0]), one(top[1], best[1]), one(top[2], best[2]),
                    first == y ? 0 : y - first + 1));
        }
        return new NumberOnes(males(male[0], of[0]), males(male[1], of[1]), males(male[2], of[2]), out);
    }

    private record Top(Leader leader, long plays) {}

    private static boolean sameArtist(Map<Integer, Top[]> tops, int year, int other) {
        Top[] a = tops.get(year), b = tops.get(other);
        return b != null && a[0] != null && b[0] != null && a[0].leader.id() == b[0].leader.id();
    }

    private static One one(Top top, long best) {
        return top == null ? null : new One(top.leader, bar(top.plays, best));
    }

    private static String males(int male, int of) {
        return male + " of " + of + " male";
    }

    private static Leader leader(int id, long plays, Function<Integer, Info> info, String base) {
        Info i = info.apply(id);
        String img = switch (base) {
            case "/songs/" -> CoverUrls.songCover(id);
            case "/albums/" -> CoverUrls.album(id);
            default -> TimeframeDetailService.image(base + id);
        };
        return new Leader(id, i.name(), i.artist(), fmt(plays), TopLists.genderCode(i.gender()), base + id, img);
    }

    // ── New per year ──

    /**
     * Artists, albums or songs by the year of their first play, split {male, female, other}, over {@code years} (every
     * year between the first and the last, so quiet ones show). {@code query} is the page's list query: a bar opens the list of the ones first played that year;
     * null when the list can't show them.
     */
    static NewYears newYears(String measure, Map<Integer, long[]> byYear, List<Integer> years, String query) {
        List<NewBar> bars = new ArrayList<>();
        long max = 0;
        long[] all = new long[3];
        for (int y : years) {
            long[] v = byYear.getOrDefault(y, new long[3]);
            max = Math.max(max, v[0] + v[1] + v[2]);
            for (int g = 0; g < 3; g++) all[g] += v[g];
        }
        for (int y : years) {
            long[] v = byYear.getOrDefault(y, new long[3]);
            long total = v[0] + v[1] + v[2];
            bars.add(new NewBar(shortYear(y), total == 0 ? "–" : fmt(total), bar(v[0], max), bar(v[2], max), bar(v[1], max),
                    total == 0 || query == null ? null : "/" + measure + "?" + CatalogDetailService.join(query,
                            "firstListenedDateMode=between&firstListenedDateFrom=01/01/" + y + "&firstListenedDateTo=31/12/" + y + "&view=table"),
                    total == 0 ? y + ": no new " + measure : y + ": " + amount(measure, total) + " · " + fmt(v[0]) + " male · "
                            + CatalogDetailService.malePct2(v) + "%"));
        }
        long total = all[0] + all[1] + all[2];
        String note = total == 0 ? "nothing played yet" : amount(measure, total) + " · " + fmt(all[0]) + " male · " + CatalogDetailService.malePct2(all) + "%";
        return new NewYears(measure, note, bars);
    }

    private static String amount(String measure, long n) {
        return fmt(n) + " new " + (n == 1 ? measure.substring(0, measure.length() - 1) : measure);
    }

    private static int bar(long v, long max) {
        return max == 0 || v == 0 ? 0 : (int) Math.max(1, Math.round(v * 100.0 / max));
    }

    private static String shortYear(int y) {
        return "'" + String.valueOf(y).substring(2);
    }

    private static String fmt(long n) {
        return String.format(Locale.US, "%,d", n);
    }
}
