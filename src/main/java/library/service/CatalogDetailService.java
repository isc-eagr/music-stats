package library.service;

import library.service.TopLists.TopColumn;
import library.util.LegacyPlays;
import library.util.TimeFormatUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * The Library page: any combination of genres, subgenres, languages, ethnicities, countries, genders, release years and
 * listen years ({@link CatalogFilters}), or the whole library with nothing picked. Hero bars split by gender, artists to
 * time over the years, The Mix by every measure, top lists, number ones and first plays per year and when you play it.
 * With exactly one value picked (listen years aside) the page is about that item, so it also gets its rank among its
 * peers, overall and per year, and the periods it won.
 *
 * Every attribute follows the override cascade (song, then album, then artist) the list pages use.
 */
@Service
public class CatalogDetailService {

    /** The Library page's path; its picks are query params ({@link CatalogFilters#href}). */
    public static final String PAGE = "/library";

    /** A secondary catalog: its URL, list filter param and the SQL that resolves a song, album or artist to it. */
    public enum Dimension {
        GENRE("genre", "Genre", "Genres", "genres", "Genre",
                "COALESCE(s.override_genre_id, al.override_genre_id, ar.genre_id)"),
        SUBGENRE("subgenre", "Subgenre", "Subgenres", "subgenres", "SubGenre",
                "COALESCE(s.override_subgenre_id, al.override_subgenre_id, ar.subgenre_id)"),
        LANGUAGE("language", "Language", "Languages", "languages", "Language",
                "COALESCE(s.override_language_id, al.override_language_id, ar.language_id)"),
        ETHNICITY("ethnicity", "Ethnicity", "Ethnicities", "ethnicities", "Ethnicity",
                "COALESCE(s.override_ethnicity_id, ar.ethnicity_id)"),
        COUNTRY("country", "Country", "Countries", "countries", null, "ar.country");

        public final String param;
        public final String label;
        public final String plural;
        public final String path;
        final String table;
        final String songExpr;

        Dimension(String param, String label, String plural, String path, String table, String songExpr) {
            this.param = param;
            this.label = label;
            this.plural = plural;
            this.path = path;
            this.table = table;
            this.songExpr = songExpr;
        }

        /** The artist's own value of this catalog, as the Artists list filters it. */
        String artistExpr() {
            return switch (this) {
                case GENRE -> "ar.genre_id";
                case SUBGENRE -> "ar.subgenre_id";
                case LANGUAGE -> "ar.language_id";
                case ETHNICITY -> "ar.ethnicity_id";
                case COUNTRY -> "ar.country";
            };
        }

        /** The album's value (album override first), as the Albums list filters it. */
        String albumExpr() {
            return switch (this) {
                case GENRE -> "COALESCE(al.override_genre_id, ar.genre_id)";
                case SUBGENRE -> "COALESCE(al.override_subgenre_id, ar.subgenre_id)";
                case LANGUAGE -> "COALESCE(al.override_language_id, ar.language_id)";
                default -> artistExpr();
            };
        }

        /** Country has no lookup table: the name is the key. */
        boolean byName() {
            return table == null;
        }

        /** The Library page with only this value picked. */
        String detailHref(String key) {
            return PAGE + "?" + param + "=" + CatalogFilters.enc(key);
        }
    }

    /** The tab The Mix opens on for a page about one catalog value; any other page opens on genres. */
    private static final Map<Dimension, Dimension> LEAD = Map.of(Dimension.GENRE, Dimension.SUBGENRE, Dimension.SUBGENRE, Dimension.COUNTRY);

    static final String[] WEEKDAYS = {"Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"};
    static final String[] WEEKDAY_NAMES = {"Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"};
    static final String[] MONTHS = {"January", "February", "March", "April", "May", "June", "July", "August",
            "September", "October", "November", "December"};

    /**
     * Gender split under a hero bar: formatted counts, whole-number shares for the bar widths (male, other, female add up
     * to 100), the gender-filtered list links (null = not clickable), the two-decimal shares (no % sign) and the tooltip.
     */
    public record GenderSplit(String male, String female, int malePct, int otherPct, int femalePct,
                              String maleHref, String femaleHref, String maleShare, String femaleShare, String title) {}
    /**
     * One hero bar, shared by the catalog and timeframe detail pages: label and total on top ({@code href} opens the
     * filtered list), the male / female / other bar under it when {@code split} is set, and an optional {@code note}
     * ({@code tone} up / down colors a change against the comparison period).
     */
    public record HeroBar(String label, String value, String note, String tone, String href, GenderSplit split) {
        public static HeroBar plain(String label, String value) {
            return new HeroBar(label, value, null, "", null, null);
        }
    }
    /** Plays or time per year stacked by gender, as SVG paths over a 1000 x 220 box. */
    public record Stream(String male, String other, String female, String note) {}
    /** One measure of a year pill: rank among peers (null = none that year, or a page without peers) and the year's value. */
    public record YearValue(String measure, Integer rank, String value, String title) {}
    /** One year under the chart, with a value per measure (artists, albums, songs, plays, time). */
    public record YearPill(int year, String label, List<YearValue> values) {}
    /** One measure's stream of the Over the years chart. */
    public record YearStream(String measure, Stream stream) {}
    /** {@code male} is the two-decimal male share (no % sign), {@code maleCount} the male plays behind it. */
    public record PeerRow(int rank, String name, String href, String plays, double malePct, int otherPct, int barPct,
                          boolean self, String male, String maleCount) {
        public PeerRow withRank(int newRank) {
            return new PeerRow(newRank, name, href, plays, malePct, otherPct, barPct, self, male, maleCount);
        }
    }
    public record Bar(String value, String label, int height, boolean best, String title) {}
    /**
     * A labelled band behind a group of bars; {@code left} and {@code width} are CSS lengths. {@code share} is the
     * whole-number share, {@code shareText} the shown two-decimal share (no % sign) and {@code count} the plays behind it.
     */
    public record Band(String name, int share, String shareText, String count, String left, String width, String icon) {}
    public record Rhythm(List<Band> hourBands, List<Bar> hours, String hourNote,
                         List<Band> weekBands, List<Bar> week, String weekNote,
                         List<Band> monthBands, List<Bar> months, String monthNote, String excludedNote) {}
    /** A measure of The Mix: {@code id} as the hero boxes and the Show buttons name it, {@code label} its column header. */
    public record MixMeasure(String id, String label) {}
    /** The Mix's measures, in column order. */
    public static final List<MixMeasure> MIX_MEASURES = List.of(new MixMeasure("artists", "Artists"),
            new MixMeasure("albums", "Albums"), new MixMeasure("songs", "Songs"), new MixMeasure("plays", "Plays"),
            new MixMeasure("time", "Time"));
    /** A Mix row's bar for one measure: length against the row with the most, male and other parts in % of it. */
    public record MixBar(int barPct, int malePct, int otherPct) {}
    /**
     * One measure of a Mix row: the value and its share of the page's total (two decimals, no % sign), the male part and
     * its share of the row, with the raw numbers the columns sort by. {@code delta} is the change of the share against a
     * comparison period, in points with two decimals ("+0.61", "\u22121.90"); null when there is nothing to compare with
     * (catalog pages, or an empty comparison period). {@code tone} is up / down / empty. {@code href} / {@code maleHref} open
     * its list (all or male only), as the overview tables do; null when no list can show it.
     */
    public record MixCell(String measure, String value, String share, String male, String malePct, String href, String maleHref,
                          long raw, long maleRaw, double maleShare, MixBar bar, String delta, double deltaPts, String tone) {}
    /** One value of a Mix tab; {@code href} opens that value's page, or adds it to the Library page's picks (null for the unset row). */
    public record MixRow(String name, String href, boolean unset, List<MixCell> cells) {}
    /** One tab of The Mix: {@code id} is the measure's param (genre, releaseYear...), {@code column} the name column's header. */
    public record MixTab(String id, String label, String column, List<MixRow> rows) {
        /** False when no row has a value (no subgenres yet): the tab would only say "Not set". */
        boolean hasValues() {
            return rows.stream().anyMatch(r -> !r.unset());
        }

        public List<MixMeasure> measures() {
            return MIX_MEASURES;
        }
    }
    /**
     * What The Mix counts: a song's plays (a song row on catalog pages, one play on timeframe pages). {@code song} is the
     * song key (a linked group counts once), artists and albums go by the artist's gender, songs, plays and time by the song's.
     * {@code keys} are the song's values and {@code released} its release year; the artists and albums The Mix counts come from a {@link MixScope}.
     */
    record MixUnit(Map<Dimension, String> keys, String released, int artist, Integer album, int song, long plays, long time, int gender) {}

    /**
     * What a tab of The Mix groups by: a catalog, the release year (the song's date, else its album's) or the listen year.
     * {@code song}, {@code artist} and {@code album} give each one's value; {@code artist} is null for release years, where
     * an artist counts in every year it has a song from, and all three are for listen years, which are counted play by play.
     * {@code artistList} is false when the Artists list can't show its artists, so that count opens nothing.
     */
    record MixBy(String id, String label, String column, Function<MixUnit, String> song, Function<String[], String> artist,
                 Function<String[], String> album, Function<String, String> href, boolean artistList) {
        static final MixBy RELEASE_YEAR = new MixBy("releaseYear", "Release years", "Released", MixUnit::released, null,
                r -> r == null ? null : r[MixLevels.YEAR], k -> null, false);
        static final MixBy LISTEN_YEAR = new MixBy("listenYear", "Listen years", "Listened", null, null, null, k -> null, true);

        static MixBy of(Dimension d) {
            return new MixBy(d.param, d.plural, d.label, u -> u.keys().get(d), r -> MixLevels.value(r, d), r -> MixLevels.value(r, d),
                    d::detailHref, true);
        }

        /** The same tab with other name links, and without links to the Artists list unless {@code artistLinks}. */
        MixBy linking(Function<String, String> to, boolean artistLinks) {
            return new MixBy(id, label, column, song, artist, album, to, artistList && artistLinks);
        }
    }

    /** The artists and albums The Mix counts, as the Artists and Albums lists a row links to would list them. */
    record MixScope(Set<Integer> artists, Set<Integer> albums) {
        /** The artists and albums of these plays (a period's lists: whoever was played in it). */
        static MixScope played(List<MixUnit> units) {
            Set<Integer> artists = new HashSet<>(), albums = new HashSet<>();
            for (MixUnit u : units) {
                artists.add(u.artist());
                if (u.album() != null) albums.add(u.album());
            }
            return new MixScope(artists, albums);
        }
    }

    /**
     * Every artist's own catalog values and every album's (album override first, then its artist's), keyed by id, so The
     * Mix counts artists and albums the way the Artists and Albums lists filter them. The last slots are the (artist's)
     * gender id, its bucket (0 male, 1 female, 2 other, -1 none) and, for albums, the release year.
     */
    record MixLevels(Map<Integer, String[]> artists, Map<Integer, String[]> albums) {
        static final int GENDER = Dimension.values().length, BUCKET = GENDER + 1, YEAR = GENDER + 2;

        static MixLevels load(JdbcTemplate jdbc) {
            String artistCols = java.util.Arrays.stream(Dimension.values()).map(d -> d.artistExpr() + " AS k_" + d.param)
                    .collect(Collectors.joining(", "));
            String albumCols = java.util.Arrays.stream(Dimension.values()).map(d -> d.albumExpr() + " AS k_" + d.param)
                    .collect(Collectors.joining(", "));
            Map<Integer, String[]> artists = new HashMap<>(), albums = new HashMap<>();
            String gender = "ar.gender_id AS gid, (SELECT g.name FROM Gender g WHERE g.id = ar.gender_id) AS gname, ";
            jdbc.query("SELECT ar.id, NULL AS y, " + gender + artistCols + " FROM Artist ar",
                    (RowCallbackHandler) rs -> artists.put(rs.getInt("id"), row(rs)));
            jdbc.query("SELECT al.id, strftime('%Y', al.release_date) AS y, " + gender + albumCols
                    + " FROM Album al JOIN Artist ar ON ar.id = al.artist_id", (RowCallbackHandler) rs -> albums.put(rs.getInt("id"), row(rs)));
            return new MixLevels(artists, albums);
        }

        private static String[] row(java.sql.ResultSet rs) throws java.sql.SQLException {
            String[] out = new String[YEAR + 1];
            for (Dimension d : Dimension.values()) out[d.ordinal()] = rs.getString("k_" + d.param);
            out[GENDER] = rs.getString("gid");
            out[BUCKET] = String.valueOf(bucket(rs.getString("gname")));
            out[YEAR] = rs.getString("y");
            return out;
        }

        /**
         * The Library page's scope: the artists and albums whose own values pass its filters, as its Artists and Albums
         * lists show them. Listen years keep only those played then and release years, which artists don't have, only the
         * artists with a song in the slice ({@code slice} holds the artists and albums of its songs).
         */
        MixScope scope(CatalogFilters filters, MixScope slice) {
            Set<Integer> a = new HashSet<>(), b = new HashSet<>();
            List<String> years = filters.releaseYears();
            artists.forEach((id, r) -> { if (passes(r, filters)) a.add(id); });
            albums.forEach((id, r) -> { if (passes(r, filters) && (years.isEmpty() || years.contains(r[YEAR]))) b.add(id); });
            if (filters.hasListenYears() || !years.isEmpty()) a.retainAll(slice.artists());
            if (filters.hasListenYears()) b.retainAll(slice.albums());
            return new MixScope(a, b);
        }

        private static boolean passes(String[] r, CatalogFilters filters) {
            for (Map.Entry<Dimension, List<String>> f : filters.values().entrySet()) {
                if (!f.getValue().contains(r[f.getKey().ordinal()])) return false;
            }
            return filters.genders().isEmpty() || filters.genders().contains(r[GENDER]);
        }

        private static int bucketOf(String[] r) {
            return r == null ? -1 : Integer.parseInt(r[BUCKET]);
        }

        private static String value(String[] r, Dimension d) {
            return slot(r, d.ordinal());
        }

        /** An artist's own value of {@code d}, as the Artists list filters it. */
        String artistValue(int id, Dimension d) {
            return value(artists.get(id), d);
        }

        /** An album's value of {@code d} (album override first, then its artist's), as the Albums list filters it. */
        String albumValue(int id, Dimension d) {
            return value(albums.get(id), d);
        }

        String artistGender(int id) {
            return slot(artists.get(id), GENDER);
        }

        String albumGender(int id) {
            return slot(albums.get(id), GENDER);
        }

        String albumReleased(int id) {
            return slot(albums.get(id), YEAR);
        }

        private static String slot(String[] r, int slot) {
            return r == null ? null : r[slot];
        }
    }

    /** One big number of the hero: "#1" + "of 18 genres by plays", "12.40%" + "of all your plays". {@code top} is a podium rank. */
    public record Stand(String value, String label, String note, boolean top) {}

    /**
     * {@code title} is what is picked ("Reggaeton / Rap · Colombia · Female"). {@code about} is the measure of the picked
     * value when there is only one, else null; {@code ranked} says that value has peers (any measure but listen years), so
     * the page shows its ranks, the periods it won and where it sits. {@code empty} = nothing matches the picks.
     */
    public record Detail(String title, CatalogMeasure about, boolean ranked, boolean empty,
                         List<CatalogFilters.Selector> selectors, String clearHref, String typeLabel, String parentName,
                         String parentHref, String theme, List<Stand> standing, String firstPlay,
                         String lastPlay, List<HeroBar> bars,
                         List<MixTab> mix, List<YearStream> yearStreams,
                         List<YearPill> years, CatalogPeriods.Won won, CatalogPeriods.NumberOnes numberOnes,
                         List<CatalogPeriods.NewYears> newYears, List<PeerRow> byPlays, List<PeerRow> byMale, Rhythm rhythm,
                         String topNote, List<TopColumn> tops, long plays) {
        public List<MixMeasure> measures() {
            return MIX_MEASURES;
        }
    }

    private final JdbcTemplate jdbcTemplate;

    public CatalogDetailService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    private AppConfigService appConfigService;

    /** Optional, so services built by hand (tests) count every song on its own. */
    @org.springframework.beans.factory.annotation.Autowired(required = false)
    public void setAppConfigService(AppConfigService appConfigService) {
        this.appConfigService = appConfigService;
    }

    /** "Combine linked songs" on: a linked group counts as one song, as on the Songs list. */
    private boolean combineLinkedSongs() {
        return appConfigService != null && appConfigService.isCombineLinkedSongsEnabled();
    }

    private static final String SONG_FROM = " FROM Song s JOIN Artist ar ON ar.id = s.artist_id"
            + " LEFT JOIN Album al ON al.id = s.album_id"
            + " LEFT JOIN Gender gn ON gn.id = COALESCE(s.override_gender_id, ar.gender_id) ";

    /** Gender buckets the list pages use: names with Male (not Female), names with Female, anything else. */
    static int bucket(String genderName) {
        if (genderName == null) return -1;
        String n = genderName.toLowerCase(Locale.ROOT);
        if (n.contains("female")) return 1;
        if (n.contains("male")) return 0;
        return 2;
    }

    /**
     * Where the old page of one catalog value (/genres/1, with its filters in {@code params}) lives now: the Library page
     * with that value picked. Empty when the key names nothing.
     */
    public Optional<String> pageOf(Dimension dim, String rawKey, Map<String, List<String>> params) {
        String key = normalizeKey(dim, rawKey);
        if (key == null) return Optional.empty();
        Integer found = dim.byName() ? jdbcTemplate.queryForObject("SELECT COUNT(*) FROM Artist WHERE country = ?", Integer.class, key)
                : jdbcTemplate.queryForObject("SELECT COUNT(*) FROM " + dim.table + " WHERE id = ?", Integer.class, Integer.parseInt(key));
        if (found == null || found == 0) return Optional.empty();
        return Optional.of(CatalogFilters.from(dim, params).with(CatalogMeasure.of(dim), key).href(PAGE));
    }

    /** The page for these picks; values that name nothing are dropped. */
    public Detail build(CatalogFilters requested) {
        CatalogFilters.Lookups lookups = CatalogFilters.Lookups.load(jdbcTemplate);
        CatalogFilters filters = requested.known(lookups);
        CatalogFilters.Pick single = filters.single().orElse(null);
        CatalogMeasure about = single == null ? null : single.measure();
        // The value the page is about, when it has peers to stand among
        boolean ranked = about != null && about != CatalogMeasure.LISTEN_YEAR;
        String key = ranked ? single.value() : null;
        Function<String, String> peerName = k -> lookups.label(about, k);

        // The slice's songs with their plays, gender and the catalogs they resolve to
        String values = String.join(", ", java.util.Arrays.stream(Dimension.values())
                .map(d -> d.songExpr + " AS k_" + d.param).toList());
        List<SongRow> songs = jdbcTemplate.query("SELECT s.id, s.artist_id, s.album_id, COALESCE(s.length_seconds, 0) AS len, gn.name AS gname, "
                + "s.name AS sname, ar.name AS arname, al.name AS alname, " + CatalogFilters.RELEASE_EXPR + " AS released, (SELECT g.name FROM Gender g WHERE g.id = ar.gender_id) AS agname, "
                + values + ", (SELECT COUNT(*) FROM Play p WHERE p.song_id = s.id" + filters.playSql() + ") AS plays" + SONG_FROM
                + "WHERE 1 = 1" + filters.songSql(), (rs, i) -> {
                    Map<Dimension, String> keys = new java.util.EnumMap<>(Dimension.class);
                    for (Dimension d : Dimension.values()) keys.put(d, rs.getString("k_" + d.param));
                    int albumId = rs.getInt("album_id");
                    Integer album = rs.wasNull() ? null : albumId;
                    return new SongRow(rs.getInt("id"), rs.getInt("artist_id"), album, rs.getLong("len"), bucket(rs.getString("gname")),
                            bucket(rs.getString("agname")), rs.getLong("plays"), keys, rs.getString("sname"), rs.getString("arname"),
                            rs.getString("alname"), rs.getString("released"));
                }, CatalogFilters.concat(filters.playParams(), filters.songParams()));
        // Listen years keep only the songs played in them
        if (filters.hasListenYears()) songs = songs.stream().filter(x -> x.plays > 0).toList();

        // A linked group counts as one song with "Combine linked songs" on, as on the Songs list
        java.util.function.IntUnaryOperator songKey = library.util.LinkedSongSql.songKeys(jdbcTemplate, combineLinkedSongs());
        List<MixUnit> units = songs.stream().map(s -> new MixUnit(s.keys, s.released, s.artistId, s.albumId, songKey.applyAsInt(s.id),
                s.plays, s.len * (s.plays == 0 ? 1 : s.plays), s.gender)).toList();
        // Artists and albums as this page's Artists and Albums lists show them: by their own values (albums by the album
        // cascade), played or not, split by the artist's gender. The hero and The Mix both count these.
        MixLevels levels = MixLevels.load(jdbcTemplate);
        MixScope scope = levels.scope(filters, MixScope.played(units));
        MixCount total = mixTotal(units, levels, scope);
        long plays = total.value[3];
        long[] playsBy = total.by[3];

        String theme = playsBy[0] > playsBy[1] ? "gender-male" : playsBy[1] > playsBy[0] ? "gender-female" : "";
        List<HeroBar> bars = heroBars(filters, total);

        // Top artists, albums and songs by this slice's plays (an album or artist counts only its songs in it)
        Map<Integer, long[]> byArtist = TopLists.totals(), byAlbum = TopLists.totals(), bySong = TopLists.totals();
        Map<Integer, String[]> artistNames = new HashMap<>(), albumNames = new HashMap<>(), songNames = new HashMap<>();
        Map<Integer, SongRow> songById = new HashMap<>();
        // Linked versions share one row (under their most played version) with "Combine linked songs" on
        Map<Integer, SongRow> versionByKey = new HashMap<>();
        for (SongRow s : songs) {
            versionByKey.merge(songKey.applyAsInt(s.id), s, (a, b) -> b.plays > a.plays ? b : a);
        }
        for (SongRow s : songs) {
            TopLists.add(byArtist, s.artistId, s.plays, s.artistGender);
            TopLists.add(byAlbum, s.albumId, s.plays, s.artistGender);
            TopLists.add(bySong, versionByKey.get(songKey.applyAsInt(s.id)).id, s.plays, s.gender);
            artistNames.putIfAbsent(s.artistId, new String[]{s.artistName, null});
            if (s.albumId != null) albumNames.putIfAbsent(s.albumId, new String[]{s.albumName, s.artistName});
            songNames.put(s.id, new String[]{s.name, s.artistName});
            songById.put(s.id, s);
        }
        String[] unknown = {"Unknown", null};
        List<TopColumn> tops = List.of(
                TopLists.column("Artists", byArtist, id -> artistNames.getOrDefault(id, unknown), "/artists/", listLinks(bars.get(0))),
                TopLists.column("Albums", byAlbum, id -> albumNames.getOrDefault(id, unknown), "/albums/", listLinks(bars.get(1))),
                TopLists.column("Songs", bySong, id -> songNames.getOrDefault(id, unknown), "/songs/", listLinks(bars.get(2))));

        // What was played each year: artists and albums by their own values (as the hero and The Mix count them), songs,
        // plays and time by the song's; with the same counts for every peer for the yearly ranks. The same rows give each
        // year's number ones, the first and last play and the year of each first play, listen years or not (new per year).
        TreeMap<Integer, MixCount> yearCounts = new TreeMap<>();
        Map<Integer, CatalogPeriods.YearTally> yearTallies = new HashMap<>();
        Map<Integer, int[]> firstArtist = new HashMap<>(), firstAlbum = new HashMap<>(), firstSong = new HashMap<>();
        Map<Integer, List<Map<String, Long>>> peerDistinct = new HashMap<>();
        Map<Integer, Set<String>> seenPeer = new HashMap<>();
        String[] span = new String[2];
        jdbcTemplate.query("SELECT CAST(strftime('%Y', p.play_date) AS INTEGER) AS y, s.id AS sid, s.artist_id AS aid, s.album_id AS alid,"
                + " " + (ranked ? about.songExpr() : "NULL") + " AS k, (SELECT g.name FROM Gender g WHERE g.id = ar.gender_id) AS agname,"
                + " COUNT(*) AS n, MIN(p.play_date) AS f, MAX(p.play_date) AS l"
                + " FROM Play p JOIN Song s ON s.id = p.song_id JOIN Artist ar ON ar.id = s.artist_id LEFT JOIN Album al ON al.id = s.album_id"
                + " WHERE p.play_date IS NOT NULL GROUP BY 1, 2", (RowCallbackHandler) rs -> {
                    int y = rs.getInt("y");
                    if (y == 0) return;   // a date that can't be read
                    int artist = rs.getInt("aid"), albumId = rs.getInt("alid");
                    Integer album = rs.wasNull() ? null : albumId;
                    int songId = rs.getInt("sid"), song = songKey.applyAsInt(songId);
                    int ag = bucket(rs.getString("agname"));
                    firstPlayed(firstArtist, artist, y, ag);
                    if (album != null) firstPlayed(firstAlbum, album, y, ag);
                    // Every play of a song of the slice counts for its first one, in the picked listen years or not
                    SongRow mine = songById.get(songId);
                    if (mine != null) firstPlayed(firstSong, song, y, mine.gender);
                    if (filters.hasListenYears() && !filters.listenYears().contains(String.valueOf(y))) return;
                    MixCount year = yearCounts.computeIfAbsent(y, x -> new MixCount(String.valueOf(x)));
                    // Release years are the song's, not the artist's, so there only the slice's own songs bring an artist in
                    if (scope.artists().contains(artist) && (mine != null || filters.releaseYears().isEmpty())) year.count(0, artist, ag);
                    if (album != null && scope.albums().contains(album)) year.count(1, album, ag);
                    if (mine != null) {
                        long n = rs.getLong("n");
                        String f = rs.getString("f"), l = rs.getString("l");
                        year.addSong(new MixUnit(mine.keys, mine.released, artist, album, song, n, n * mine.len, mine.gender));
                        yearTallies.computeIfAbsent(y, x -> new CatalogPeriods.YearTally()).add(artist, album, song, songId, n, f);
                        if (span[0] == null || f.compareTo(span[0]) < 0) span[0] = f;
                        if (span[1] == null || l.compareTo(span[1]) > 0) span[1] = l;
                    }
                    if (!ranked) return;
                    List<Map<String, Long>> peer = peerDistinct.computeIfAbsent(y, x -> List.of(new HashMap<>(), new HashMap<>(), new HashMap<>()));
                    Set<String> seen = seenPeer.computeIfAbsent(y, x -> new HashSet<>());
                    String k = rs.getString("k");
                    // Release years aren't an artist's own: an artist counts in every one it has a song from
                    String av = about == CatalogMeasure.RELEASE_YEAR ? k : about.artistValue(levels, artist);
                    if (av != null && seen.add("a" + artist + "/" + av)) peer.get(0).merge(av, 1L, Long::sum);
                    String bv = album == null ? null : about.albumValue(levels, album);
                    if (bv != null && seen.add("b" + album)) peer.get(1).merge(bv, 1L, Long::sum);
                    if (k != null && seen.add("s" + song + "/" + k)) peer.get(2).merge(k, 1L, Long::sum);
                });
        yearCounts.values().removeIf(c -> c.value[3] == 0);

        CatalogPeriods.NumberOnes numberOnes = CatalogPeriods.numberOnes(yearTallies,
                id -> new CatalogPeriods.Info(artistNames.getOrDefault(id, unknown)[0], null, MixLevels.bucketOf(levels.artists().get(id))),
                id -> new CatalogPeriods.Info(albumNames.getOrDefault(id, unknown)[0], albumNames.getOrDefault(id, unknown)[1],
                        MixLevels.bucketOf(levels.albums().get(id))),
                id -> new CatalogPeriods.Info(songNames.getOrDefault(id, unknown)[0], songNames.getOrDefault(id, unknown)[1],
                        songById.containsKey(id) ? songById.get(id).gender : -1));
        firstArtist.keySet().retainAll(scope.artists());
        firstAlbum.keySet().retainAll(scope.albums());
        List<CatalogPeriods.NewYears> newYears = newYears(List.of(firstArtist, firstAlbum, firstSong), filters);
        List<MixTab> mix = mix(filters, lookups, about, units, scope, levels, yearCounts, total);

        Peers peers = ranked ? peers(about) : Peers.NONE;
        CatalogPeriods.Won won = ranked ? CatalogPeriods.won(about, key, peers.daily(), peers.totals().size(), peerName, LocalDate.now()) : null;

        List<YearPill> years = new ArrayList<>();
        List<List<long[]>> perMeasure = new ArrayList<>();
        for (int m = 0; m < MIX_MEASURES.size(); m++) perMeasure.add(new ArrayList<>());
        if (!yearCounts.isEmpty()) {
            for (int y = yearCounts.firstKey(); y <= yearCounts.lastKey(); y++) {
                MixCount c = yearCounts.getOrDefault(y, new MixCount(null));
                List<Map<String, Long>> peer = peerDistinct.getOrDefault(y, List.of(Map.of(), Map.of(), Map.of()));
                List<Map<String, Long>> peerMaps = List.of(peer.get(0), peer.get(1), peer.get(2),
                        peers.playsByYear().getOrDefault(y, Map.of()), peers.timeByYear().getOrDefault(y, Map.of()));
                List<YearValue> pills = new ArrayList<>();
                for (int m = 0; m < MIX_MEASURES.size(); m++) {
                    perMeasure.get(m).add(c.by[m]);
                    long amount = c.value[m];
                    String id = MIX_MEASURES.get(m).id(), text = yearAmount(m, amount);
                    // Only a page about one value has ranks; the other pills just carry the year's total
                    Integer r = !ranked || amount == 0 ? null : rankIn(peerMaps.get(m), key, peerName);
                    pills.add(new YearValue(id, r, m == 4 ? compactTime(amount) : fmt(amount), !ranked ? y + ": " + text
                            : r == null ? y + ": no " + id : y + ": #" + r + " among " + lower(about.plural()) + " · " + text));
                }
                years.add(new YearPill(y, "'" + String.valueOf(y).substring(2), pills));
            }
        }
        List<YearStream> yearStreams = new ArrayList<>();
        for (int m = 0; m < MIX_MEASURES.size(); m++) {
            yearStreams.add(new YearStream(MIX_MEASURES.get(m).id(), stream(perMeasure.get(m), years, m)));
        }

        List<PeerRow> byPlays = ranked ? peerRows(about, key, peers.totals(), peerName) : List.of();
        List<PeerRow> sortedByMale = byPlays.stream().sorted(Comparator.comparingDouble(PeerRow::malePct).reversed()
                .thenComparing(PeerRow::rank)).toList();
        List<PeerRow> byMale = new ArrayList<>();
        for (int i = 0; i < sortedByMale.size(); i++) byMale.add(sortedByMale.get(i).withRank(i + 1));

        String firstPlay = span[0] == null ? null : DetailPlaysService.displayDate(span[0].substring(0, 10));
        String lastPlay = span[1] == null ? null : DetailPlaysService.displayDate(span[1].substring(0, 10));
        LocalDate from = day(span[0]), to = day(span[1]);
        bars.add(HeroBar.plain("Avg / day", from == null || to == null ? "-"
                : String.format(Locale.US, "%.1f", plays / (double) Math.max(1, ChronoUnit.DAYS.between(from, to) + 1))));

        String typeLabel = about != null ? about.label() : filters.isEmpty() ? "Library" : "Combination";
        String parentName = null, parentHref = null;
        if (about != null && about.dimension() == Dimension.GENRE) {
            Integer subs = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM SubGenre WHERE parent_genre_id = ?", Integer.class, key);
            if (subs != null && subs > 0) typeLabel += " · " + subs + (subs == 1 ? " subgenre" : " subgenres");
        } else if (about != null && about.dimension() == Dimension.SUBGENRE) {
            List<String[]> parent = jdbcTemplate.query("SELECT g.id, g.name FROM SubGenre sg JOIN Genre g ON g.id = sg.parent_genre_id WHERE sg.id = ?",
                    (rs, i) -> new String[]{rs.getString("id"), rs.getString("name")}, key);
            if (!parent.isEmpty()) {
                parentName = parent.get(0)[1];
                parentHref = Dimension.GENRE.detailHref(parent.get(0)[0]);
            }
        }

        String title = single != null ? lookups.label(about, single.value())
                : filters.isEmpty() ? "Whole library" : String.join(" · ", filters.labels(lookups));
        boolean empty = songs.isEmpty() && total.value[0] == 0 && total.value[1] == 0;
        return new Detail(title, about, ranked, empty, filters.selectors(null, lookups), PAGE, typeLabel, parentName, parentHref, theme,
                standing(filters, lookups, about, byPlays, plays), firstPlay, lastPlay, bars, mix, yearStreams, years, won, numberOnes,
                newYears, byPlays, byMale, rhythm(filters), TopLists.maleNote(tops.get(0)), tops, plays);
    }

    /** The lists a hero bar opens, for the title of the same catalog's Top column. */
    private static TopLists.ListLinks listLinks(HeroBar bar) {
        return new TopLists.ListLinks(bar.href(), bar.split().maleHref(), bar.split().femaleHref());
    }

    /** Hero bars, as on the list cards: Artists / Albums / Songs open the filtered lists, then Plays and Time. */
    private List<HeroBar> heroBars(CatalogFilters filters, MixCount total) {
        Map<Integer, Integer> genderIds = genderIds();
        List<HeroBar> bars = new ArrayList<>();
        for (int m = 0; m < 3; m++) {
            MixMeasure measure = MIX_MEASURES.get(m);
            boolean linked = listable(filters, m);
            String list = "/" + measure.id() + "?";
            String base = list + join(filters.listQuery("gender"), "view=table&genderMode=includes&gender=");
            bars.add(new HeroBar(measure.label(), fmt(total.value[m]), null, "", linked ? list + join(filters.listQuery(null), "view=table") : null,
                    split(total.by[m], CatalogDetailService::fmt,
                            linked && genderIds.containsKey(0) ? base + genderIds.get(0) : null,
                            linked && genderIds.containsKey(1) ? base + genderIds.get(1) : null)));
        }
        bars.add(new HeroBar("Plays", fmt(total.value[3]), null, "", null, split(total.by[3], CatalogDetailService::fmt, null, null)));
        bars.add(new HeroBar("Time", TimeFormatUtils.formatTime(total.value[4]), null, "", null, split(total.by[4], TimeFormatUtils::formatTime, null, null)));
        return bars;
    }

    /**
     * The Mix's tabs: every measure but gender (each row has its split already) and the ones with a single value picked,
     * which leave nothing to compare. The lead tab first, the rest alphabetical. A name adds its value to the picks,
     * replacing that measure's.
     */
    private static List<MixTab> mix(CatalogFilters filters, CatalogFilters.Lookups lookups, CatalogMeasure about, List<MixUnit> units,
                                    MixScope scope, MixLevels levels, Map<Integer, MixCount> yearCounts, MixCount total) {
        Dimension lead = about == null || about.dimension() == null ? Dimension.GENRE : LEAD.getOrDefault(about.dimension(), Dimension.GENRE);
        List<MixTab> mix = new ArrayList<>();
        for (CatalogMeasure m : CatalogMeasure.ALL) {
            if (m == CatalogMeasure.GENDER || filters.picked(m).size() == 1) continue;
            Dimension d = m.dimension();
            Function<String, String> drill = k -> filters.with(m, k).href(PAGE);
            boolean artistLinks = filters.releaseYears().isEmpty();
            // A row sets its own measure, so only the other measures' years can keep the lists from showing it
            CatalogFilters rest = m.isYear() ? filters.with(m, "0") : filters;
            Function<String, String> query = !rest.linkable() ? k -> null
                    : d != null ? k -> mixQuery(filters.listQuery(m.param()), d, k)
                    : m == CatalogMeasure.RELEASE_YEAR ? k -> releaseQuery(filters.listQuery(m.param()), k)
                    : k -> join(filters.listQuery(m.param()), "listenedDateFrom=" + k + "-01-01&listenedDateTo=" + k + "-12-31");
            MixTab tab = m == CatalogMeasure.LISTEN_YEAR ? listenYearTab(MixBy.LISTEN_YEAR.linking(drill, artistLinks), yearCounts, total, query)
                    : d == null ? mixTab(units, MixBy.RELEASE_YEAR.linking(drill, false), CatalogDetailService::releaseLabel, query, scope, null, levels)
                    : mixTab(units, MixBy.of(d).linking(drill, artistLinks), k -> lookups.label(m, k), query, scope, null, levels);
            if (tab.hasValues()) mix.add(d == lead ? 0 : mix.size(), tab);
        }
        return mix;
    }

    /** Every value of one measure with plays: per day (who won each period), per year (yearly ranks) and {male, female, other, all}. */
    private record Peers(Map<LocalDate, Map<String, Long>> daily, Map<String, long[]> totals, Map<Integer, Map<String, Long>> playsByYear,
                         Map<Integer, Map<String, Long>> timeByYear) {
        static final Peers NONE = new Peers(Map.of(), Map.of(), Map.of(), Map.of());
    }

    private Peers peers(CatalogMeasure about) {
        Peers peers = new Peers(new HashMap<>(), new HashMap<>(), new HashMap<>(), new HashMap<>());
        jdbcTemplate.query("SELECT " + about.songExpr() + " AS k, SUBSTR(p.play_date, 1, 10) AS d, gn.name AS gname,"
                + " COUNT(*) AS n, SUM(COALESCE(s.length_seconds, 0)) AS secs FROM Play p JOIN Song s ON s.id = p.song_id"
                + " JOIN Artist ar ON ar.id = s.artist_id LEFT JOIN Album al ON al.id = s.album_id"
                + " LEFT JOIN Gender gn ON gn.id = COALESCE(s.override_gender_id, ar.gender_id)"
                + " WHERE " + about.songExpr() + " IS NOT NULL GROUP BY 1, 2, 3", (RowCallbackHandler) rs -> {
                    String k = rs.getString("k");
                    LocalDate day = day(rs.getString("d"));
                    int g = bucket(rs.getString("gname"));
                    long n = rs.getLong("n");
                    long[] t = peers.totals.computeIfAbsent(k, x -> new long[4]);
                    t[3] += n;
                    if (g >= 0) t[g] += n;
                    if (day == null) return;
                    peers.daily.computeIfAbsent(day, x -> new HashMap<>()).merge(k, n, Long::sum);
                    peers.playsByYear.computeIfAbsent(day.getYear(), x -> new HashMap<>()).merge(k, n, Long::sum);
                    peers.timeByYear.computeIfAbsent(day.getYear(), x -> new HashMap<>()).merge(k, rs.getLong("secs"), Long::sum);
                });
        return peers;
    }

    /** The peers by plays, ties by name. */
    private static List<PeerRow> peerRows(CatalogMeasure about, String key, Map<String, long[]> totals, Function<String, String> name) {
        List<Map.Entry<String, long[]>> peers = totals.entrySet().stream()
                .sorted(Comparator.comparingLong((Map.Entry<String, long[]> e) -> -e.getValue()[3])
                        .thenComparing(e -> name.apply(e.getKey()), String.CASE_INSENSITIVE_ORDER)).toList();
        long max = peers.isEmpty() ? 0 : peers.get(0).getValue()[3];
        List<PeerRow> rows = new ArrayList<>();
        for (int i = 0; i < peers.size(); i++) {
            var e = peers.get(i);
            long[] v = e.getValue();
            long gendered = v[0] + v[1] + v[2];
            rows.add(new PeerRow(i + 1, name.apply(e.getKey()), about.href(e.getKey()), fmt(v[3]),
                    gendered == 0 ? 0 : v[0] * 100.0 / gendered, shares(v)[2], pct(v[3], max), e.getKey().equals(key), malePct2(v), fmt(v[0])));
        }
        return rows;
    }

    /**
     * The hero's big numbers: the rank among its peers of a page about one value, the share of every play and, for a
     * combination, the share each picked measure's plays keep once the others are picked ("12% of your Rap plays").
     */
    private List<Stand> standing(CatalogFilters filters, CatalogFilters.Lookups lookups, CatalogMeasure about, List<PeerRow> peers, long plays) {
        List<Stand> out = new ArrayList<>();
        peers.stream().filter(PeerRow::self).findFirst().ifPresent(p -> out.add(new Stand("#" + p.rank(),
                "of " + peers.size() + " " + lower(about.plural()) + " by plays", null, p.rank() <= 3)));
        List<CatalogMeasure> picked = filters.measures();
        if (picked.isEmpty() || plays == 0) return out;
        if (picked.size() > 1) {
            List<Object> params = new ArrayList<>();
            List<String> sums = new ArrayList<>();
            for (CatalogMeasure m : picked) {
                CatalogFilters only = filters.only(m);
                sums.add("SUM(CASE WHEN 1 = 1" + only.sql() + " THEN 1 ELSE 0 END)");
                params.addAll(List.of(only.params()));
            }
            long[] own = jdbcTemplate.queryForObject("SELECT " + String.join(", ", sums) + " FROM Play p JOIN Song s ON s.id = p.song_id"
                    + " JOIN Artist ar ON ar.id = s.artist_id LEFT JOIN Album al ON al.id = s.album_id", (rs, i) -> {
                        long[] v = new long[picked.size()];
                        for (int c = 0; c < v.length; c++) v[c] = rs.getLong(c + 1);
                        return v;
                    }, params.toArray());
            for (int i = 0; i < picked.size(); i++) {
                CatalogMeasure m = picked.get(i);
                String names = filters.label(m, lookups);
                out.add(new Stand(pct2(plays, own[i]) + "%", m == CatalogMeasure.LISTEN_YEAR ? "of your plays in " + names
                        : m == CatalogMeasure.RELEASE_YEAR ? "of your plays of " + names + " releases" : "of your " + names + " plays",
                        fmt(plays) + " of " + fmt(own[i]) + " plays", false));
            }
        }
        Long all = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM Play WHERE song_id IS NOT NULL", Long.class);
        if (all != null && all > 0) out.add(new Stand(pct2(plays, all) + "%", "of all your plays", fmt(plays) + " of " + fmt(all) + " plays", false));
        return out;
    }

    private static String lower(String s) {
        return s.toLowerCase(Locale.ROOT);
    }

    /** Keeps the earliest year (and that row's gender bucket) an id was played. */
    private static void firstPlayed(Map<Integer, int[]> firsts, int id, int year, int gender) {
        firsts.merge(id, new int[]{year, gender}, (a, b) -> b[0] < a[0] ? b : a);
    }

    /** New artists, albums and songs per year over one shared range of years; only the listen years with that filter on. */
    private static List<CatalogPeriods.NewYears> newYears(List<Map<Integer, int[]>> firsts, CatalogFilters filters) {
        List<Map<Integer, long[]>> counts = new ArrayList<>();
        TreeMap<Integer, Integer> seen = new TreeMap<>();
        for (Map<Integer, int[]> first : firsts) {
            Map<Integer, long[]> byYear = new HashMap<>();
            for (int[] f : first.values()) {
                if (filters.hasListenYears() && !filters.listenYears().contains(String.valueOf(f[0]))) continue;
                byYear.computeIfAbsent(f[0], x -> new long[3])[f[1] < 0 ? 2 : f[1]]++;
                seen.merge(f[0], 1, Integer::sum);
            }
            counts.add(byYear);
        }
        if (seen.isEmpty()) return List.of();
        List<Integer> years = java.util.stream.IntStream.rangeClosed(seen.firstKey(), seen.lastKey()).boxed().toList();
        List<CatalogPeriods.NewYears> out = new ArrayList<>();
        for (int m = 0; m < counts.size(); m++) {
            out.add(CatalogPeriods.newYears(MIX_MEASURES.get(m).id(), counts.get(m), years, listable(filters, m) ? filters.listQuery(null) : null));
        }
        return out;
    }

    /**
     * Whether the Artists (0), Albums (1) or Songs list can show exactly this slice: not with gaps between the picked years,
     * nor artists by release year.
     */
    private static boolean listable(CatalogFilters filters, int measure) {
        return filters.linkable() && (measure != 0 || filters.releaseYears().isEmpty());
    }

    /** The day of a play date, null when it holds none. */
    /** The day of a stored play date ("2024-05-01 13:45" or just the day), null when it cannot be read. */
    private static LocalDate day(String date) {
        try {
            return date == null || date.length() < 10 ? null : LocalDate.parse(date.substring(0, 10));
        } catch (java.time.format.DateTimeParseException e) {
            return null;
        }
    }

    /** Ids as their canonical number, country names as given; null when the key cannot name an item. */
    static String normalizeKey(Dimension dim, String rawKey) {
        if (rawKey == null || rawKey.isBlank()) return null;
        if (dim.byName()) return rawKey;
        try {
            return String.valueOf(Integer.parseInt(rawKey.trim()));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    /** {@code gender} is the song's own bucket (override first), {@code artistGender} the artist's, used for artist and album tops. */
    private record SongRow(int id, int artistId, Integer albumId, long len, int gender, int artistGender, long plays,
                           Map<Dimension, String> keys, String name, String artistName, String albumName, String released) {}

    /** Bucket (0 male, 1 female) to the Gender id the list filters take. */
    private Map<Integer, Integer> genderIds() {
        Map<Integer, Integer> ids = new HashMap<>();
        jdbcTemplate.query("SELECT id, name FROM Gender ORDER BY id", (RowCallbackHandler) rs -> {
            int b = bucket(rs.getString("name"));
            if (b == 0 || b == 1) ids.putIfAbsent(b, rs.getInt("id"));
        });
        return ids;
    }

    private static Integer rankIn(Map<String, Long> year, String key, Function<String, String> name) {
        if (!year.containsKey(key)) return null;
        long mine = year.get(key);
        String myName = name.apply(key);
        int rank = 1;
        for (var e : year.entrySet()) {
            if (e.getKey().equals(key)) continue;
            if (e.getValue() > mine || (e.getValue() == mine && name.apply(e.getKey()).compareToIgnoreCase(myName) < 0)) rank++;
        }
        return rank;
    }

    /** Male bottom, other in the middle, female on top; x spreads the years over 1000, y over 220. */
    static Stream stream(List<long[]> perYear, List<YearPill> years, int measure) {
        if (perYear.isEmpty()) return new Stream("", "", "", null);
        Stream paths = paths(perYear);
        int n = perYear.size();
        int peak = 0;
        for (int i = 1; i < n; i++) {
            long[] v = perYear.get(i), p = perYear.get(peak);
            if (v[0] + v[1] + v[2] > p[0] + p[1] + p[2]) peak = i;
        }
        long[] pv = perYear.get(peak);
        long peakTotal = pv[0] + pv[1] + pv[2];
        String note = peakTotal == 0 ? null : "Peak year " + years.get(peak).year() + " with " + yearAmount(measure, peakTotal);
        return new Stream(paths.male(), paths.other(), paths.female(), note);
    }

    /** A measure's amount with its unit: "3 plays", "1 artist", "2h 05m listened". */
    private static String yearAmount(int measure, long v) {
        if (measure == 4) return TimeFormatUtils.formatTime(v) + " listened";
        String unit = MIX_MEASURES.get(measure).id();
        return fmt(v) + " " + (v == 1 ? unit.substring(0, unit.length() - 1) : unit);
    }

    /** Stacked areas (male bottom, other, female on top) for values {male, female, other} spread over a 1000 x 220 box. */
    static Stream paths(List<long[]> values) {
        if (values.isEmpty()) return new Stream("", "", "", null);
        long max = values.stream().mapToLong(v -> v[0] + v[1] + v[2]).max().orElse(0);
        int n = values.size();
        double[] x = new double[n], y0 = new double[n], y1 = new double[n], y2 = new double[n];
        for (int i = 0; i < n; i++) {
            long[] v = values.get(i);
            x[i] = n == 1 ? 500 : i * 1000.0 / (n - 1);
            y0[i] = 220 - scale(v[0], max);
            y1[i] = 220 - scale(v[0] + v[2], max);
            y2[i] = 220 - scale(v[0] + v[1] + v[2], max);
        }
        double[] base = new double[n];
        java.util.Arrays.fill(base, 220);
        return new Stream(area(x, base, y0), area(x, y0, y1), area(x, y1, y2), null);
    }

    /** Short time for the year pills: minutes under an hour, hours under 1,000, days after that. */
    public static String compactTime(long seconds) {
        if (seconds < 3600) return (seconds / 60) + "m";
        long hours = Math.round(seconds / 3600.0);
        return hours < 1000 ? hours + "h" : Math.round(seconds / 86400.0) + "d";
    }

    private static double scale(long v, long max) {
        return max == 0 ? 0 : v * 205.0 / max;
    }

    /** Closed path between a lower and an upper line. */
    static String area(double[] x, double[] lower, double[] upper) {
        StringBuilder sb = new StringBuilder();
        boolean single = x.length == 1;
        double[] xs = single ? new double[]{480, 520} : x;
        double[] lo = single ? new double[]{lower[0], lower[0]} : lower;
        double[] up = single ? new double[]{upper[0], upper[0]} : upper;
        for (int i = 0; i < xs.length; i++) sb.append(i == 0 ? "M" : " L").append(num(xs[i])).append(',').append(num(up[i]));
        for (int i = xs.length - 1; i >= 0; i--) sb.append(" L").append(num(xs[i])).append(',').append(num(lo[i]));
        return sb.append(" Z").toString();
    }

    private static String num(double v) {
        return String.format(Locale.US, "%.1f", v);
    }

    /** Hour of day, day of week and month of year, leaving out the initial Last.fm load like the Plays tab. */
    private Rhythm rhythm(CatalogFilters filters) {
        return rhythm(" FROM Play p JOIN Song s ON s.id = p.song_id JOIN Artist ar ON ar.id = s.artist_id"
                + " LEFT JOIN Album al ON al.id = s.album_id WHERE 1 = 1" + filters.sql() + " AND", filters.params());
    }

    /** Same panels over every play in the library, matched or not (the Home page). */
    public Rhythm globalRhythm() {
        return rhythm(" FROM Play p WHERE");
    }

    private Rhythm rhythm(String fromWhere, Object... params) {
        long[] hours = new long[24], week = new long[7], months = new long[12];
        long[] excluded = new long[1];
        jdbcTemplate.query("SELECT CAST(strftime('%H', p.play_date) AS INTEGER) AS h, CAST(strftime('%w', p.play_date) AS INTEGER) AS w,"
                + " CAST(strftime('%m', p.play_date) AS INTEGER) AS m, p.play_date LIKE '" + LegacyPlays.INITIAL_LOAD_DAY + "%' AS ex,"
                + " COUNT(*) AS n" + fromWhere + " strftime('%H', p.play_date) IS NOT NULL"
                + " GROUP BY 1, 2, 3, 4", (RowCallbackHandler) rs -> {
                    long n = rs.getLong("n");
                    if (rs.getBoolean("ex")) {
                        excluded[0] += n;
                        return;
                    }
                    hours[rs.getInt("h")] += n;
                    week[(rs.getInt("w") + 6) % 7] += n;
                    months[rs.getInt("m") - 1] += n;
                }, params);
        return rhythm(hours, week, months, excluded[0]);
    }

    /** Band shares and peak notes carry two decimals and the plays behind them. */
    static Rhythm rhythm(long[] hours, long[] week, long[] months, long excluded) {
        long hSum = sum(hours), hMax = max(hours);
        String[] bandNames = {"Night", "Morning", "Afternoon", "Evening"};
        List<Band> hourBands = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            long part = 0;
            for (int h = i * 6; h < i * 6 + 6; h++) part += hours[h];
            hourBands.add(band(bandNames[i], part, hSum, (i * 25) + "%", null, null));
        }
        int peakHour = indexOfMax(hours);
        List<Bar> hourBars = new ArrayList<>();
        for (int h = 0; h < 24; h++) {
            hourBars.add(new Bar(null, null, hMax == 0 ? 0 : (int) Math.max(hours[h] > 0 ? 2 : 0, Math.round(hours[h] * 110.0 / hMax)),
                    hMax > 0 && h == peakHour, String.format("%02d:00 · %s plays", h, fmt(hours[h]))));
        }
        String hourNote = hSum == 0 ? "No listen times recorded"
                : String.format(Locale.US, "Peak hour %02d:00 · ", peakHour) + peakShare(hours[peakHour], hSum);

        long wSum = sum(week);
        List<Band> weekBands = List.of(
                columnBand("Weekdays", 0, 5, 7, part(week, 0, 5), wSum, null),
                columnBand("Weekend", 5, 2, 7, part(week, 5, 7), wSum, null));
        List<Bar> weekBars = columnBars(week, WEEKDAYS, WEEKDAY_NAMES);
        int peakDay = indexOfMax(week);
        String weekNote = wSum == 0 ? "No plays yet"
                : "Peak day " + WEEKDAY_NAMES[peakDay] + " · " + peakShare(week[peakDay], wSum);

        long mSum = sum(months);
        long winter = months[0] + months[1] + months[11];
        List<Band> monthBands = List.of(
                columnBand("Winter", 0, 2, 12, winter, mSum, "winter"),
                columnBand("Spring", 2, 3, 12, part(months, 2, 5), mSum, "spring"),
                columnBand("Summer", 5, 3, 12, part(months, 5, 8), mSum, "summer"),
                columnBand("Fall", 8, 3, 12, part(months, 8, 11), mSum, "fall"),
                columnBand(null, 11, 1, 12, 0, mSum, "winter"));
        String[] initials = {"J", "F", "M", "A", "M", "J", "J", "A", "S", "O", "N", "D"};
        List<Bar> monthBars = columnBars(months, initials, MONTHS);
        int peakMonth = indexOfMax(months);
        String monthNote = mSum == 0 ? "No plays yet"
                : "Peak month " + MONTHS[peakMonth] + " · " + peakShare(months[peakMonth], mSum);

        String excludedNote = excluded == 0 ? null : "Leaves out " + fmt(excluded) + " plays from "
                + DetailPlaysService.displayDate(LegacyPlays.INITIAL_LOAD_DAY) + ", the initial Last.fm load without real listen dates.";
        return new Rhythm(hourBands, hourBars, hourNote, weekBands, weekBars, weekNote, monthBands, monthBars, monthNote, excludedNote);
    }

    /** Band over {@code count} of {@code columns} bar columns 6px apart, the layout of the Plays tab month bars. */
    private static Band columnBand(String name, int first, int count, int columns, long part, long total, String icon) {
        int gaps = (columns - 1) * 6;
        String left = "calc((100% - " + gaps + "px) * " + first + " / " + columns + " + " + (first * 6) + "px)";
        String width = "calc((100% - " + gaps + "px) * " + count + " / " + columns + " + " + ((count - 1) * 6) + "px)";
        return band(name, part, total, left, width, icon);
    }

    private static Band band(String name, long part, long total, String left, String width, String icon) {
        int share = total == 0 ? 0 : (int) Math.round(part * 100.0 / total);
        return new Band(name, share, pct2(part, total), fmt(part) + " plays", left, width, icon);
    }

    /** "1,234 plays · 12.34%". */
    private static String peakShare(long part, long total) {
        return fmt(part) + " plays · " + pct2(part, total) + "%";
    }

    private static List<Bar> columnBars(long[] values, String[] labels, String[] names) {
        long max = max(values);
        int best = indexOfMax(values);
        List<Bar> bars = new ArrayList<>();
        for (int i = 0; i < values.length; i++) {
            bars.add(new Bar(values[i] == 0 ? "" : fmt(values[i]), labels[i],
                    max == 0 || values[i] == 0 ? 0 : (int) Math.max(2, Math.round(values[i] * 92.0 / max)),
                    max > 0 && i == best, names[i] + ": " + fmt(values[i]) + " plays"));
        }
        return bars;
    }

    private static long part(long[] v, int from, int to) {
        long s = 0;
        for (int i = from; i < to; i++) s += v[i];
        return s;
    }

    private static long sum(long[] v) {
        return part(v, 0, v.length);
    }

    private static long max(long[] v) {
        long m = 0;
        for (long x : v) m = Math.max(m, x);
        return m;
    }

    private static int indexOfMax(long[] v) {
        int best = 0;
        for (int i = 1; i < v.length; i++) if (v[i] > v[best]) best = i;
        return best;
    }

    /** Male, female and other shares that add up to 100; values from the first three buckets. */
    static int[] shares(long[] v) {
        long total = v[0] + v[1] + v[2];
        if (total == 0) return new int[]{0, 0, 0};
        int m = (int) Math.round(v[0] * 100.0 / total);
        int f = (int) Math.round(v[1] * 100.0 / total);
        f = Math.min(f, 100 - m);
        return new int[]{m, f, 100 - m - f};
    }

    // ── The Mix: one row per value of a catalog, with artists, albums, songs, plays and time ──

    private static final String MIX_NULL = "\u0000";

    /** Distinct artists, albums and songs, plays and time of one catalog value (or of everything), each split by gender. */
    static final class MixCount {
        final String key;
        final long[] value = new long[5];
        final long[][] by = new long[5][3];
        private final List<Set<Integer>> seen = List.of(new HashSet<>(), new HashSet<>(), new HashSet<>());

        MixCount(String key) {
            this.key = key;
        }

        void addSong(MixUnit u) {
            count(2, u.song(), u.gender());
            value[3] += u.plays();
            value[4] += u.time();
            if (u.gender() >= 0) {
                by[3][u.gender()] += u.plays();
                by[4][u.gender()] += u.time();
            }
        }

        void count(int measure, int id, int gender) {
            if (!seen.get(measure).add(id)) return;
            value[measure]++;
            if (gender >= 0) by[measure][gender]++;
        }
    }

    /**
     * Units counted per value of {@code by}, most played first, unset values (null key) last. Songs, plays and time go by
     * the song's value; artists by the artist's own value and albums by the album's, as the Artists and Albums lists filter
     * them, so a count and the list it opens agree.
     */
    static List<MixCount> mixCounts(List<MixUnit> units, MixBy by, MixLevels levels, MixScope scope) {
        Map<String, MixCount> map = new LinkedHashMap<>();
        Function<String, MixCount> row = k -> map.computeIfAbsent(k == null ? MIX_NULL : k, x -> new MixCount(k));
        for (MixUnit u : units) row.apply(by.song().apply(u)).addSong(u);
        if (by.artist() == null) {
            for (MixUnit u : units) {
                if (scope.artists().contains(u.artist())) {
                    row.apply(by.song().apply(u)).count(0, u.artist(), MixLevels.bucketOf(levels.artists().get(u.artist())));
                }
            }
        } else for (int id : scope.artists()) {
            String[] r = levels.artists().get(id);
            row.apply(by.artist().apply(r)).count(0, id, MixLevels.bucketOf(r));
        }
        for (int id : scope.albums()) {
            String[] r = levels.albums().get(id);
            row.apply(by.album().apply(r)).count(1, id, MixLevels.bucketOf(r));
        }
        return map.values().stream().sorted(Comparator.comparing((MixCount c) -> c.key == null)
                .thenComparingLong(c -> -c.value[3]).thenComparingLong(c -> -c.value[4])
                .thenComparingLong(c -> -c.value[0])).toList();
    }

    static MixCount mixTotal(List<MixUnit> units, MixLevels levels, MixScope scope) {
        MixCount total = new MixCount(null);
        units.forEach(total::addSong);
        scope.artists().forEach(id -> total.count(0, id, MixLevels.bucketOf(levels.artists().get(id))));
        scope.albums().forEach(id -> total.count(1, id, MixLevels.bucketOf(levels.albums().get(id))));
        return total;
    }

    /**
     * One tab of The Mix: every value of {@code by} with plays. {@code before} holds the comparison period's units (null
     * on catalog pages): each measure then gets its share change against that period.
     */
    static MixTab mixTab(List<MixUnit> units, MixBy by, Function<String, String> label, Function<String, String> query,
                         MixScope scope, List<MixUnit> before, MixLevels levels) {
        MixCount total = mixTotal(units, levels, scope);
        MixScope beforeScope = before == null ? null : MixScope.played(before);
        MixCount beforeTotal = before == null ? null : mixTotal(before, levels, beforeScope);
        Map<String, MixCount> was = new HashMap<>();
        if (before != null) mixCounts(before, by, levels, beforeScope).forEach(c -> was.put(c.key == null ? MIX_NULL : c.key, c));
        // A value can hold artists or albums without plays of its own (every song overridden elsewhere): it still shows
        List<MixCount> counts = mixCounts(units, by, levels, scope).stream()
                .filter(c -> java.util.Arrays.stream(c.value).anyMatch(v -> v > 0)).toList();
        return mixTab(by, counts, total, was, beforeTotal, label, query);
    }

    /** The Mix by listen year: {@code years} holds what was played in each one, {@code total} the page's own totals. */
    private static MixTab listenYearTab(MixBy by, Map<Integer, MixCount> years, MixCount total, Function<String, String> query) {
        List<MixCount> counts = years.values().stream().filter(c -> c.value[3] > 0)
                .sorted(Comparator.comparingLong(c -> -c.value[3])).toList();
        return mixTab(by, counts, total, Map.of(), null, Function.identity(), query);
    }

    /** {@code query} gives the list query behind a row's counts, null when the lists can't show them. */
    private static MixTab mixTab(MixBy by, List<MixCount> counts, MixCount total, Map<String, MixCount> was, MixCount beforeTotal,
                                 Function<String, String> label, Function<String, String> query) {
        long[] max = new long[5];
        for (MixCount c : counts) for (int m = 0; m < 5; m++) max[m] = Math.max(max[m], c.value[m]);
        List<MixRow> rows = new ArrayList<>();
        for (MixCount c : counts) {
            List<MixCell> cells = new ArrayList<>();
            String q = query.apply(c.key);
            for (int m = 0; m < 5; m++) {
                cells.add(mixCell(m, c, total, max[m], was.get(c.key == null ? MIX_NULL : c.key), beforeTotal,
                        m == 0 && !by.artistList() ? null : q));
            }
            rows.add(new MixRow(label.apply(c.key), c.key == null ? null : by.href().apply(c.key), c.key == null, cells));
        }
        return new MixTab(by.id(), by.label(), by.column(), rows);
    }

    private static MixCell mixCell(int m, MixCount c, MixCount total, long max, MixCount was, MixCount beforeTotal, String query) {
        java.util.function.LongFunction<String> f = m == 4 ? TimeFormatUtils::formatTime : CatalogDetailService::fmt;
        long v = c.value[m], male = c.by[m][0], gendered = c.by[m][0] + c.by[m][1] + c.by[m][2];
        int[] s = shares(c.by[m]);
        String delta = null;
        double pts = 0;
        if (beforeTotal != null && beforeTotal.value[m] > 0 && total.value[m] > 0) {
            long then = was == null ? 0 : was.value[m];
            pts = Math.round((v * 100.0 / total.value[m] - then * 100.0 / beforeTotal.value[m]) * 100) / 100.0;
            delta = (pts > 0 ? "+" : pts < 0 ? "\u2212" : "") + String.format(Locale.US, "%.2f", Math.abs(pts));
        }
        return new MixCell(MIX_MEASURES.get(m).id(), f.apply(v), pct2(v, total.value[m]), f.apply(male), pct2(male, gendered),
                // No male link on a 0 (a Female slice has no male artists to open)
                query == null ? null : mixListHref(m, query, false), male == 0 || query == null ? null : mixListHref(m, query, true), v, male, share(male, gendered), new MixBar(pct(v, max), s[0], s[2]), delta, pts,
                delta == null || pts == 0 ? "" : pts > 0 ? "up" : "down");
    }

    /** Share as a number with two decimals (75.24), 0 when the whole is empty. */
    private static double share(long part, long whole) {
        return whole == 0 ? 0 : Math.round(part * 10000.0 / whole) / 100.0;
    }

    private static int pct(long v, long max) {
        return max == 0 ? 0 : (int) Math.max(v > 0 ? 2 : 0, Math.round(v * 100.0 / max));
    }

    /** Share of a whole with two decimals, no % sign ("75.24"); "0.00" when the whole is empty. */
    static String pct2(long part, long whole) {
        return whole == 0 ? "0.00" : String.format(Locale.US, "%.2f", part * 100.0 / whole);
    }

    /** Male share of values bucketed {male, female, other}, two decimals, no % sign. */
    static String malePct2(long[] by) {
        return pct2(by[0], by[0] + by[1] + by[2]);
    }

    /** Gender split of values bucketed {male, female, other}; the tooltip gives each gender's value ({@code f} formats it) and share. */
    static GenderSplit split(long[] v, Function<Long, String> f, String maleHref, String femaleHref) {
        int[] s = shares(v);
        long total = v[0] + v[1] + v[2];
        String title = f.apply(v[0]) + " male · " + pct2(v[0], total) + "% · " + f.apply(v[1]) + " female · " + pct2(v[1], total) + "%"
                + (v[2] > 0 ? " · " + f.apply(v[2]) + " other · " + pct2(v[2], total) + "%" : "");
        return new GenderSplit(f.apply(v[0]), f.apply(v[1]), s[0], s[2], s[1], maleHref, femaleHref, pct2(v[0], total), pct2(v[1], total), title);
    }

    /** Two query strings in one, either of them possibly empty. */
    static String join(String a, String b) {
        return a.isEmpty() ? b : b.isEmpty() ? a : a + "&" + b;
    }

    /** List query for the page ({@code filter}) plus the {@code by} value, or {@code by} being empty for the unset row. */
    static String mixQuery(String filter, Dimension by, String key) {
        String row = key == null ? by.param + "Mode=isnull" : by.param + "=" + CatalogFilters.enc(key) + "&" + by.param + "Mode=includes";
        return join(filter, row);
    }

    /** Label of a Mix release year; null is a song or album without a release date. */
    static String releaseLabel(String year) {
        return year == null ? "Not set" : year;
    }

    /** List query for the page ({@code filter}) plus one release year, or no release date for the unset row. */
    static String releaseQuery(String filter, String year) {
        return join(filter, year == null ? "releaseDateMode=isnull"
                : "releaseDateMode=between&releaseDateFrom=01/01/" + year + "&releaseDateTo=31/12/" + year);
    }

    /**
     * The list a Mix count opens, as on the overview tables: artists and albums their lists, songs the Songs table, plays
     * and time the Songs table sorted by them; {@code male} keeps male artists only.
     */
    static String mixListHref(int measure, String query, boolean male) {
        String list = measure == 0 ? "/artists?" : measure == 1 ? "/albums?" : "/songs?";
        String sort = measure == 3 ? "&sortby=plays&sortdir=desc" : measure == 4 ? "&sortby=time&sortdir=desc" : "";
        // The male link replaces any gender filter of the page: a repeated gender / genderMode makes the lists drop it
        String q = male ? java.util.Arrays.stream(query.split("&")).filter(p -> !p.startsWith("gender=") && !p.startsWith("genderMode="))
                .collect(Collectors.joining("&")) + "&gender=2&genderMode=includes" : query;
        return list + q + sort + "&view=table";
    }

    private static String fmt(long n) {
        return String.format(Locale.US, "%,d", n);
    }
}
