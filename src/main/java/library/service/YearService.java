package library.service;

import library.dto.YearCardDTO;
import library.util.LinkedSongSql;
import library.util.RandomSortUtils;
import library.util.TimeFormatUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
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
import java.util.function.IntUnaryOperator;
import java.util.stream.Collectors;

@Service
public class YearService {

    private static final String RELEASE_YEAR = "CAST(strftime('%Y', COALESCE(s.release_date, al.release_date)) AS INTEGER)";

    private final JdbcTemplate jdbcTemplate;

    public YearService(JdbcTemplate jdbcTemplate) {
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

    /** Plays per song (and year they were heard in), so the song's details are joined once and not per play. */
    private static String songPlays(boolean listen) {
        return "SELECT " + (listen ? "strftime('%Y', play_date) AS year, " : "") + """
                song_id, COUNT(*) AS plays, SUM(account = 'vatito') AS primary_plays,
                SUM(account = 'robertlover') AS legacy_plays
                FROM Play\s""" + (listen ? "WHERE play_date IS NOT NULL GROUP BY 1, 2" : "GROUP BY song_id");
    }

    /** The songs, artists and albums of one year, or of one gender in it. */
    private static final class Totals {
        private final Set<Integer> songs = new HashSet<>();
        private final Set<Integer> artists = new HashSet<>();
        private final Set<Integer> albums = new HashSet<>();
        private int plays;
        private long seconds;

        private void addPlays(int songKey, int songPlays, long songSeconds) {
            songs.add(songKey);
            plays += songPlays;
            seconds += songSeconds;
        }

        private void addArtist(int artistId, Integer albumId) {
            artists.add(artistId);
            if (albumId != null) albums.add(albumId);
        }
    }

    private static final class YearTotals {
        private final Totals all = new Totals();
        private final Map<String, Totals> byGender = Map.of("male", new Totals(), "female", new Totals(), "other", new Totals());
        private final TopItems.Tally top = new TopItems.Tally();
        private int primaryPlays;
        private int legacyPlays;
    }

    /** One pass over the played songs: every year's card, first year first. */
    private List<YearCardDTO> loadYears(boolean listen) {
        Map<Integer, String> genders = new HashMap<>();
        jdbcTemplate.query("SELECT id, name FROM Gender", (RowCallbackHandler) rs -> {
            String name = rs.getString("name").toLowerCase(Locale.ROOT);
            genders.put(rs.getInt("id"), name.contains("female") ? "female" : name.contains("male") ? "male" : "other");
        });
        IntUnaryOperator songKeys = LinkedSongSql.songKeys(jdbcTemplate, combineLinkedSongs());
        Map<Integer, YearTotals> years = new TreeMap<>();
        jdbcTemplate.query("WITH p AS MATERIALIZED (" + songPlays(listen) + ") SELECT "
                + (listen ? "CAST(p.year AS INTEGER)" : RELEASE_YEAR) + """
                 AS year, s.id AS song_id, ar.id AS artist_id, al.id AS album_id, p.plays, p.primary_plays,
                       p.legacy_plays, s.length_seconds * p.plays AS seconds, ar.gender_id AS artist_gender_id,
                       COALESCE(s.override_gender_id, ar.gender_id) AS song_gender_id
                FROM p JOIN Song s ON s.id = p.song_id JOIN Artist ar ON ar.id = s.artist_id
                LEFT JOIN Album al ON al.id = s.album_id
                """, (RowCallbackHandler) rs -> {
            int yearValue = rs.getInt("year");
            if (rs.wasNull()) return;
            YearTotals year = years.computeIfAbsent(yearValue, y -> new YearTotals());
            int songId = rs.getInt("song_id"), artistId = rs.getInt("artist_id"), plays = rs.getInt("plays");
            int songKey = songKeys.applyAsInt(songId);
            int rawAlbumId = rs.getInt("album_id");
            Integer albumId = rs.wasNull() ? null : rawAlbumId;
            long seconds = rs.getLong("seconds");
            year.primaryPlays += rs.getInt("primary_plays");
            year.legacyPlays += rs.getInt("legacy_plays");
            year.all.addPlays(songKey, plays, seconds);
            year.all.addArtist(artistId, albumId);
            // Artists and albums go by the artist's own gender, songs, plays and time by the song's (override first)
            String songGender = genders.get(rs.getInt("song_gender_id")), artistGender = genders.get(rs.getInt("artist_gender_id"));
            if (songGender != null) year.byGender.get(songGender).addPlays(songKey, plays, seconds);
            if (artistGender != null) year.byGender.get(artistGender).addArtist(artistId, albumId);
            year.top.add(artistId, albumId, songId, plays);
        });
        if (!listen) {
            loadReleasedAlbums(years, genders);
        }
        List<YearCardDTO> cards = years.entrySet().stream()
                .map(e -> card(e.getKey(), listen ? "listen" : "release", e.getValue()))
                .collect(Collectors.toCollection(ArrayList::new));
        TopItems.name(jdbcTemplate, cards);
        return cards;
    }

    /**
     * A release year's albums are the albums released in it (their own date, as the Albums list filters them), not the
     * albums of the songs released in it.
     */
    private void loadReleasedAlbums(Map<Integer, YearTotals> years, Map<Integer, String> genders) {
        years.values().forEach(year -> {
            year.all.albums.clear();
            year.byGender.values().forEach(totals -> totals.albums.clear());
        });
        jdbcTemplate.query("""
                SELECT al.id, CAST(strftime('%Y', al.release_date) AS INTEGER) AS year, ar.gender_id
                FROM Album al JOIN Artist ar ON ar.id = al.artist_id WHERE al.release_date IS NOT NULL
                """, (RowCallbackHandler) rs -> {
            YearTotals year = years.get(rs.getInt("year"));
            if (year == null) return;
            year.all.albums.add(rs.getInt("id"));
            String gender = genders.get(rs.getInt("gender_id"));
            if (gender != null) year.byGender.get(gender).albums.add(rs.getInt("id"));
        });
    }

    private static YearCardDTO card(int year, String type, YearTotals totals) {
        Totals all = totals.all;
        Totals male = totals.byGender.get("male"), female = totals.byGender.get("female"), other = totals.byGender.get("other");
        YearCardDTO dto = new YearCardDTO();
        dto.setYear(year);
        dto.setYearType(type);
        dto.setPlayCount(all.plays);
        dto.setVatitoPlayCount(totals.primaryPlays);
        dto.setRobertloverPlayCount(totals.legacyPlays);
        dto.setTimeListened(all.seconds);
        dto.setTimeListenedFormatted(TimeFormatUtils.formatTime(all.seconds));
        dto.setArtistCount(all.artists.size());
        dto.setAlbumCount(all.albums.size());
        dto.setSongCount(all.songs.size());
        dto.setMaleCount(male.songs.size());
        dto.setFemaleCount(female.songs.size());
        dto.setOtherCount(other.songs.size());
        dto.setMaleArtistCount(male.artists.size());
        dto.setFemaleArtistCount(female.artists.size());
        dto.setOtherArtistCount(other.artists.size());
        dto.setMaleAlbumCount(male.albums.size());
        dto.setFemaleAlbumCount(female.albums.size());
        dto.setOtherAlbumCount(other.albums.size());
        dto.setMalePlayCount(male.plays);
        dto.setFemalePlayCount(female.plays);
        dto.setOtherPlayCount(other.plays);
        dto.setMaleTimeListened(male.seconds);
        dto.setFemaleTimeListened(female.seconds);
        dto.setOtherTimeListened(other.seconds);
        dto.setTopArtistId(totals.top.topArtist());
        dto.setTopAlbumId(totals.top.topAlbum());
        dto.setTopSongId(totals.top.topSong());
        return dto;
    }

    /** Listen and release years sort the same way; missing numbers count as 0 and missing shares go last. */
    private static Comparator<YearCardDTO> comparator(String sortBy, boolean descending) {
        return switch (sortBy == null ? "year" : sortBy.toLowerCase(Locale.ROOT)) {
            case "plays" -> byNumber(YearCardDTO::getPlayCount, descending);
            case "primary_plays" -> byNumber(YearCardDTO::getVatitoPlayCount, descending);
            case "legacy_plays" -> byNumber(YearCardDTO::getRobertloverPlayCount, descending);
            case "time" -> byNumber(YearCardDTO::getTimeListened, descending);
            case "artists" -> byNumber(YearCardDTO::getArtistCount, descending);
            case "albums" -> byNumber(YearCardDTO::getAlbumCount, descending);
            case "songs" -> byNumber(YearCardDTO::getSongCount, descending);
            case "maleartists" -> byNumber(YearCardDTO::getMaleArtistCount, descending);
            case "malealbums" -> byNumber(YearCardDTO::getMaleAlbumCount, descending);
            case "malesongs" -> byNumber(YearCardDTO::getMaleCount, descending);
            case "maleplays" -> byNumber(YearCardDTO::getMalePlayCount, descending);
            case "maletime" -> byNumber(YearCardDTO::getMaleTimeListened, descending);
            case "maleartistpct" -> byShare(YearCardDTO::getMaleArtistPercentage, descending);
            case "malealbumpct" -> byShare(YearCardDTO::getMaleAlbumPercentage, descending);
            case "malesongpct" -> byShare(YearCardDTO::getMaleSongPercentage, descending);
            case "maleplaypct" -> byShare(YearCardDTO::getMalePlayPercentage, descending);
            case "maletimepct" -> byShare(YearCardDTO::getMaleTimePercentage, descending);
            default -> byNumber(YearCardDTO::getYear, descending);
        };
    }

    private static Comparator<YearCardDTO> byNumber(Function<YearCardDTO, ? extends Number> value, boolean descending) {
        Comparator<YearCardDTO> c = Comparator.comparingLong(year -> value.apply(year) == null ? 0L : value.apply(year).longValue());
        return descending ? c.reversed() : c;
    }

    private static Comparator<YearCardDTO> byShare(Function<YearCardDTO, Double> share, boolean descending) {
        Comparator<Double> order = descending ? Comparator.reverseOrder() : Comparator.naturalOrder();
        return Comparator.comparing(share, Comparator.nullsLast(order));
    }

    private static List<YearCardDTO> sorted(List<YearCardDTO> years, String sortBy, String sortDir, Integer randomSeed) {
        if ("random".equalsIgnoreCase(sortBy)) {
            RandomSortUtils.shuffle(years, randomSeed);
        } else {
            years.sort(comparator(sortBy, "desc".equalsIgnoreCase(sortDir)));
        }
        return years;
    }

    public List<YearCardDTO> getListenYears(String sortBy, String sortDir) {
        return getListenYears(sortBy, sortDir, null);
    }

    /** Years by when their plays happened, with an empty card for a year in between without any. */
    public List<YearCardDTO> getListenYears(String sortBy, String sortDir, Integer randomSeed) {
        Map<Integer, YearCardDTO> played = loadYears(true).stream()
                .collect(Collectors.toMap(YearCardDTO::getYear, Function.identity()));
        List<YearCardDTO> years = CatalogFilters.Lookups.listenYears(jdbcTemplate).stream()
                .map(year -> played.containsKey(year) ? played.get(year) : card(year, "listen", new YearTotals()))
                .collect(Collectors.toCollection(ArrayList::new));
        return sorted(years, sortBy, sortDir, randomSeed);
    }

    public List<YearCardDTO> getReleaseYears(String sortBy, String sortDir) {
        return getReleaseYears(sortBy, sortDir, null);
    }

    /** Years by when their songs came out: the song's release date, else its album's. Ties follow the sort direction. */
    public List<YearCardDTO> getReleaseYears(String sortBy, String sortDir, Integer randomSeed) {
        List<YearCardDTO> years = loadYears(false);
        if ("desc".equalsIgnoreCase(sortDir)) {
            Collections.reverse(years);
        }
        return sorted(years, sortBy, sortDir, randomSeed);
    }

    public long countReleaseYears() {
        String sql = "SELECT COUNT(DISTINCT strftime('%Y', COALESCE(s.release_date, al.release_date))) " +
                     "FROM Song s LEFT JOIN Album al ON s.album_id = al.id " +
                     "WHERE COALESCE(s.release_date, al.release_date) IS NOT NULL";
        Long count = jdbcTemplate.queryForObject(sql, Long.class);
        return count != null ? count : 0;
    }
}
