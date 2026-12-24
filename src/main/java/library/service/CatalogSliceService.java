package library.service;

import library.dto.CatalogCardStats;
import library.dto.CatalogWinningPeriodStatsDTO;
import library.service.CatalogDetailService.Dimension;
import library.service.CatalogFilters.Selector;
import library.service.CatalogWinningPeriodService.CatalogAttribute;
import library.util.RandomSortUtils;
import library.util.TimeFormatUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.stereotype.Service;
import org.springframework.util.MultiValueMap;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/**
 * Filtered secondary catalog lists (Genres, Subgenres, Languages, Ethnicities, Countries): narrows a list to a slice
 * ({@link CatalogFilters}: other catalogs, gender, release and listen years) and recomputes every card stat, the
 * number ones and the winning periods inside that slice, the way the Library page does.
 *
 * Inside a slice, artists and albums are counted from the slice's songs (by the artist's gender), so a genre's artist
 * count is "artists with songs in this genre and slice" rather than the unfiltered list's "artists whose own genre it is".
 */
@Service
public class CatalogSliceService {

    /** URL params that make the slice; everything else on a list page (search, sort, view) is kept on its links. */
    private static final Set<String> SLICE_PARAMS = Set.of("genre", "subgenre", "language", "ethnicity", "country", "gender",
            "releaseYear", "listenYear");

    /**
     * What a list page shows of its slice: {@code selectors} for the selector bar, {@code clearHref} the page without
     * picks and {@code listSuffix} the params its Artists / Albums / Songs links add. {@code linkable} is false when those
     * lists can't show the slice (picked years with gaps), so the counts open nothing.
     */
    public record SliceView(CatalogFilters filters, boolean filtered, List<Selector> selectors, String clearHref, String listSuffix,
                            boolean linkable) {

        /** False when the Artists list can't show the slice: it has no release dates. */
        public boolean artistsLinkable() {
            return linkable && filters.releaseYears().isEmpty();
        }

        /** {@code href} with this slice's params, for a row's link to its page. */
        public String detail(String href) {
            return filters.href(href);
        }
    }

    private final JdbcTemplate jdbcTemplate;
    private final CatalogWinningPeriodService winningPeriodService;

    public CatalogSliceService(JdbcTemplate jdbcTemplate, CatalogWinningPeriodService winningPeriodService) {
        this.jdbcTemplate = jdbcTemplate;
        this.winningPeriodService = winningPeriodService;
    }

    /** The slice of a list page ({@code page} = the catalog it lists, left out of the selectors) from its request params. */
    public SliceView view(Dimension page, String path, MultiValueMap<String, String> params) {
        CatalogFilters.Lookups lookups = CatalogFilters.Lookups.load(jdbcTemplate);
        CatalogFilters filters = CatalogFilters.from(page, params).known(lookups);
        List<String> kept = new ArrayList<>();
        params.forEach((k, values) -> {
            if (SLICE_PARAMS.contains(k)) return;
            for (String v : values) kept.add(CatalogFilters.enc(k) + "=" + CatalogFilters.enc(v == null ? "" : v));
        });
        String base = kept.isEmpty() ? path : path + "?" + String.join("&", kept);
        return new SliceView(filters, !filters.isEmpty(), filters.selectors(page, lookups), base, filters.listSuffix(null), filters.linkable());
    }

    private static final class Agg {
        long plays, vatito, legacy, time, songs;
        final long[] songsBy = new long[3], playsBy = new long[3], timeBy = new long[3];
        final Set<Integer> artists = new HashSet<>(), albums = new HashSet<>();
        final List<Set<Integer>> artistsBy = List.of(new HashSet<>(), new HashSet<>(), new HashSet<>());
        final List<Set<Integer>> albumsBy = List.of(new HashSet<>(), new HashSet<>(), new HashSet<>());
        final Map<Integer, Long> artistPlays = new LinkedHashMap<>(), albumPlays = new LinkedHashMap<>(), songPlays = new LinkedHashMap<>();
    }

    /** Names and gender ids behind the number ones: {name, artist name, gender id}. */
    private record Named(String name, String artist, Integer genderId) {}

    /**
     * Recomputes {@code items} (one list page's cards, already searched by name) inside {@code filters}: drops the cards
     * with nothing in the slice, then sets the stats, number ones and winning periods and sorts like the list does.
     */
    public <T extends CatalogWinningPeriodStatsDTO & CatalogCardStats> List<T> apply(Dimension dim, CatalogFilters filters, List<T> items,
                                                                                     String sortBy, String sortDir, Integer randomSeed) {
        Map<String, Agg> aggs = new HashMap<>();
        Map<Integer, Named> artistNames = new HashMap<>(), albumNames = new HashMap<>(), songNames = new HashMap<>();
        String sql = "WITH pc AS MATERIALIZED (SELECT p.song_id, COUNT(*) AS n,"
                + " SUM(CASE WHEN p.account = 'vatito' THEN 1 ELSE 0 END) AS v,"
                + " SUM(CASE WHEN p.account = 'robertlover' THEN 1 ELSE 0 END) AS r"
                + " FROM Play p WHERE p.song_id IS NOT NULL" + filters.playSql() + " GROUP BY p.song_id)"
                + " SELECT CAST(" + dim.songExpr + " AS TEXT) AS k, s.id AS sid, s.name AS sname, s.artist_id AS aid, ar.name AS aname,"
                + " s.album_id AS alid, al.name AS alname, COALESCE(s.length_seconds, 0) AS len, gn.name AS gname, ga.name AS agname,"
                + " ar.gender_id AS agid, COALESCE(s.override_gender_id, ar.gender_id) AS sgid,"
                + " COALESCE(pc.n, 0) AS n, COALESCE(pc.v, 0) AS v, COALESCE(pc.r, 0) AS r"
                + " FROM Song s JOIN Artist ar ON ar.id = s.artist_id LEFT JOIN Album al ON al.id = s.album_id"
                + " LEFT JOIN Gender gn ON gn.id = COALESCE(s.override_gender_id, ar.gender_id) LEFT JOIN Gender ga ON ga.id = ar.gender_id"
                + " LEFT JOIN pc ON pc.song_id = s.id"
                + " WHERE " + dim.songExpr + " IS NOT NULL" + filters.songSql()
                // Listen years keep only the songs played in them
                + (filters.hasListenYears() ? " AND pc.n > 0" : "") + " ORDER BY s.id";
        jdbcTemplate.query(sql, (RowCallbackHandler) rs -> {
            Agg a = aggs.computeIfAbsent(rs.getString("k"), k -> new Agg());
            long n = rs.getLong("n");
            long t = rs.getLong("len") * (n == 0 ? 1 : n);
            int song = rs.getInt("sid"), artist = rs.getInt("aid");
            int albumRaw = rs.getInt("alid");
            Integer album = rs.wasNull() ? null : albumRaw;
            int g = CatalogDetailService.bucket(rs.getString("gname")), ag = CatalogDetailService.bucket(rs.getString("agname"));
            a.plays += n;
            a.vatito += rs.getLong("v");
            a.legacy += rs.getLong("r");
            a.time += t;
            a.songs++;
            a.artists.add(artist);
            if (album != null) a.albums.add(album);
            if (g >= 0) {
                a.songsBy[g]++;
                a.playsBy[g] += n;
                a.timeBy[g] += t;
            }
            if (ag >= 0) {
                a.artistsBy.get(ag).add(artist);
                if (album != null) a.albumsBy.get(ag).add(album);
            }
            if (n > 0) {
                a.artistPlays.merge(artist, n, Long::sum);
                if (album != null) a.albumPlays.merge(album, n, Long::sum);
                a.songPlays.merge(song, n, Long::sum);
            }
            Integer agid = intOrNull(rs.getObject("agid")), sgid = intOrNull(rs.getObject("sgid"));
            artistNames.putIfAbsent(artist, new Named(rs.getString("aname"), null, agid));
            if (album != null) albumNames.putIfAbsent(album, new Named(rs.getString("alname"), rs.getString("aname"), agid));
            songNames.putIfAbsent(song, new Named(rs.getString("sname"), rs.getString("aname"), sgid));
        }, CatalogFilters.concat(filters.playParams(), filters.songParams()));

        List<T> out = new ArrayList<>();
        for (T item : items) {
            Agg a = aggs.get(item.getCatalogKey());
            if (a == null) continue;
            set(item, a, artistNames, albumNames, songNames);
            out.add(item);
        }
        winningPeriodService.populateWinningCounts(out, CatalogCardStats::getCatalogKey, CatalogAttribute.valueOf(dim.name()), filters);
        sort(out, sortBy, sortDir, randomSeed);
        return out;
    }

    private static void set(CatalogCardStats item, Agg a, Map<Integer, Named> artists, Map<Integer, Named> albums, Map<Integer, Named> songs) {
        item.setPlayCount((int) a.plays);
        item.setVatitoPlayCount((int) a.vatito);
        item.setRobertloverPlayCount((int) a.legacy);
        item.setTimeListened(a.time);
        item.setTimeListenedFormatted(TimeFormatUtils.formatTime(a.time));
        item.setArtistCount(a.artists.size());
        item.setAlbumCount(a.albums.size());
        item.setSongCount((int) a.songs);
        item.setMaleCount((int) a.songsBy[0]);
        item.setFemaleCount((int) a.songsBy[1]);
        item.setOtherCount((int) a.songsBy[2]);
        item.setMaleArtistCount(a.artistsBy.get(0).size());
        item.setFemaleArtistCount(a.artistsBy.get(1).size());
        item.setOtherArtistCount(a.artistsBy.get(2).size());
        item.setMaleAlbumCount(a.albumsBy.get(0).size());
        item.setFemaleAlbumCount(a.albumsBy.get(1).size());
        item.setOtherAlbumCount(a.albumsBy.get(2).size());
        item.setMalePlayCount((int) a.playsBy[0]);
        item.setFemalePlayCount((int) a.playsBy[1]);
        item.setOtherPlayCount((int) a.playsBy[2]);
        item.setMaleTimeListened(a.timeBy[0]);
        item.setFemaleTimeListened(a.timeBy[1]);
        item.setOtherTimeListened(a.timeBy[2]);

        Integer artist = top(a.artistPlays), album = top(a.albumPlays), song = top(a.songPlays);
        Named ar = artist == null ? null : artists.get(artist), al = album == null ? null : albums.get(album),
                so = song == null ? null : songs.get(song);
        item.setTopArtistId(artist);
        item.setTopArtistName(ar == null ? null : ar.name());
        item.setTopArtistGenderId(ar == null ? null : ar.genderId());
        item.setTopAlbumId(album);
        item.setTopAlbumName(al == null ? null : al.name());
        item.setTopAlbumArtistName(al == null ? null : al.artist());
        item.setTopAlbumGenderId(al == null ? null : al.genderId());
        item.setTopSongId(song);
        item.setTopSongName(so == null ? null : so.name());
        item.setTopSongArtistName(so == null ? null : so.artist());
        item.setTopSongGenderId(so == null ? null : so.genderId());
    }

    private static Integer intOrNull(Object o) {
        return o == null ? null : ((Number) o).intValue();
    }

    /** Most played id, the first one seen on ties; null when nothing was played. */
    private static Integer top(Map<Integer, Long> plays) {
        Integer best = null;
        long max = 0;
        for (var e : plays.entrySet()) {
            if (e.getValue() > max) {
                max = e.getValue();
                best = e.getKey();
            }
        }
        return best;
    }

    /** The list pages' sorts, in Java: values with no data last in either direction, ties by name. */
    static <T extends CatalogWinningPeriodStatsDTO & CatalogCardStats> void sort(List<T> items, String sortBy, String sortDir, Integer randomSeed) {
        String by = sortBy == null ? "name" : sortBy.toLowerCase(Locale.ROOT);
        if ("random".equals(by)) {
            RandomSortUtils.shuffle(items, randomSeed);
            return;
        }
        if (CatalogWinningPeriodService.isWinningPeriodSort(by)) {
            CatalogWinningPeriodService.sortByWinningPeriod(items, by, sortDir, CatalogCardStats::getName);
            return;
        }
        Function<T, Comparable<?>> key = switch (by) {
            case "plays" -> CatalogCardStats::getPlayCount;
            case "primary_plays" -> CatalogCardStats::getVatitoPlayCount;
            case "legacy_plays" -> CatalogCardStats::getRobertloverPlayCount;
            case "time" -> CatalogCardStats::getTimeListened;
            case "artists" -> CatalogCardStats::getArtistCount;
            case "songs" -> CatalogCardStats::getSongCount;
            case "albums" -> CatalogCardStats::getAlbumCount;
            case "maleartistpct" -> CatalogCardStats::getMaleArtistPercentage;
            case "malealbumpct" -> CatalogCardStats::getMaleAlbumPercentage;
            case "malesongpct" -> CatalogCardStats::getMaleSongPercentage;
            case "maleplaypct" -> CatalogCardStats::getMalePlayPercentage;
            case "maletimepct" -> CatalogCardStats::getMaleTimePercentage;
            case "maleartists" -> CatalogCardStats::getMaleArtistCount;
            case "malealbums" -> CatalogCardStats::getMaleAlbumCount;
            case "malesongs" -> CatalogCardStats::getMaleCount;
            case "maleplays" -> CatalogCardStats::getMalePlayCount;
            case "maletime" -> CatalogCardStats::getMaleTimeListened;
            case "genre" -> i -> i.getParentSortName() == null ? null : i.getParentSortName().toLowerCase(Locale.ROOT);
            default -> i -> i.getName() == null ? null : i.getName().toLowerCase(Locale.ROOT);
        };
        boolean desc = "desc".equalsIgnoreCase(sortDir);
        @SuppressWarnings({"unchecked", "rawtypes"})
        Comparator<T> byKey = (x, y) -> {
            Comparable a = key.apply(x), b = key.apply(y);
            if (a == null || b == null) return a == null ? (b == null ? 0 : 1) : -1;
            int c = a.compareTo(b);
            return desc ? -c : c;
        };
        items.sort(byKey.thenComparing(i -> i.getName() == null ? "" : i.getName(), String.CASE_INSENSITIVE_ORDER));
    }
}
