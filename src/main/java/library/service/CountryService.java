package library.service;

import library.dto.CountryCardDTO;
import library.util.RandomSortUtils;
import library.util.TimeFormatUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

@Service
public class CountryService {
    
    private final JdbcTemplate jdbcTemplate;
    private final CatalogWinningPeriodService winningPeriodService;
    
    public CountryService(JdbcTemplate jdbcTemplate, CatalogWinningPeriodService winningPeriodService) {
        this.jdbcTemplate = jdbcTemplate;
        this.winningPeriodService = winningPeriodService;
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

    
    public List<CountryCardDTO> getCountries(String name, String sortBy, String sortDir) {
        return getCountries(name, sortBy, sortDir, null);
    }

    public List<CountryCardDTO> getCountries(String name, String sortBy, String sortDir, Integer randomSeed) {
        return getCountries(name, sortBy, sortDir, randomSeed, CatalogFilters.NONE);
    }

    /** With filters, the list narrows to that slice and every card stat is recomputed inside it ({@link CatalogSliceService}). */
    public List<CountryCardDTO> getCountries(String name, String sortBy, String sortDir, Integer randomSeed, CatalogFilters filters) {

        // Determine sort direction
        String sortColumn = "country";
        String sortDirection = "desc".equalsIgnoreCase(sortDir) ? "DESC" : "ASC";
        String nullsHandling = " NULLS LAST";

        if (sortBy != null) {
            switch (sortBy.toLowerCase()) {
                case "plays":
                    sortColumn = "play_count";
                    nullsHandling = "";
                    break;
                case "primary_plays":
                    sortColumn = "vatito_play_count";
                    nullsHandling = "";
                    break;
                case "legacy_plays":
                    sortColumn = "robertlover_play_count";
                    nullsHandling = "";
                    break;
                case "time":
                    sortColumn = "time_listened";
                    nullsHandling = "";
                    break;
                case "artists":
                    sortColumn = "artist_count";
                    nullsHandling = "";
                    break;
                case "songs":
                    sortColumn = "song_count";
                    nullsHandling = "";
                    break;
                case "albums":
                    sortColumn = "album_count";
                    nullsHandling = "";
                    break;
                case "maleartistpct":
                    sortColumn = "male_artist_pct";
                    break;
                case "malealbumpct":
                    sortColumn = "male_album_pct";
                    break;
                case "malesongpct":
                    sortColumn = "male_song_pct";
                    break;
                case "maleplaypct":
                    sortColumn = "male_play_pct";
                    break;
                case "maletimepct":
                    sortColumn = "male_time_pct";
                    break;
                case "maleartists":
                    sortColumn = "male_artist_count";
                    nullsHandling = "";
                    break;
                case "malealbums":
                    sortColumn = "male_album_count";
                    nullsHandling = "";
                    break;
                case "malesongs":
                    sortColumn = "male_song_count";
                    nullsHandling = "";
                    break;
                case "maleplays":
                    sortColumn = "male_play_count";
                    nullsHandling = "";
                    break;
                case "maletime":
                    sortColumn = "male_time_listened";
                    nullsHandling = "";
                    break;
                case "random":
                    sortColumn = RandomSortUtils.sqliteTextExpression("country", randomSeed);
                    sortDirection = "";
                    nullsHandling = "";
                    break;
                default:
                    sortColumn = "country";
                    nullsHandling = "";
            }
        }

        // The original LEFT JOIN gives unplayed songs one row. Preserve that
        // listening-time contribution with weight 1, but count zero plays.
        String sql = """
            WITH song_play_counts AS MATERIALIZED (
                SELECT song_id, COUNT(*) as play_count,
                       SUM(CASE WHEN account = 'vatito' THEN 1 ELSE 0 END) as vatito_play_count,
                       SUM(CASE WHEN account = 'robertlover' THEN 1 ELSE 0 END) as robertlover_play_count
                FROM Play
                GROUP BY song_id
            ), song_country_stats AS (
            SELECT 
                ar.country,
                SUM(COALESCE(p.play_count, 0)) as play_count,
                SUM(COALESCE(p.vatito_play_count, 0)) as vatito_play_count,
                SUM(COALESCE(p.robertlover_play_count, 0)) as robertlover_play_count,
                COALESCE(SUM(s.length_seconds * COALESCE(p.play_count, 1)), 0) as time_listened,
                COUNT(DISTINCT {SONG_KEY}) as song_count,
                COUNT(DISTINCT CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN {SONG_KEY} END) as male_song_count,
                COUNT(DISTINCT CASE WHEN gn.name LIKE '%Female%' THEN {SONG_KEY} END) as female_song_count,
                COUNT(DISTINCT CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN {SONG_KEY} END) as other_song_count,
                SUM(CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN COALESCE(p.play_count, 0) ELSE 0 END) as male_play_count,
                SUM(CASE WHEN gn.name LIKE '%Female%' THEN COALESCE(p.play_count, 0) ELSE 0 END) as female_play_count,
                SUM(CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN COALESCE(p.play_count, 0) ELSE 0 END) as other_play_count,
                SUM(CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN s.length_seconds * COALESCE(p.play_count, 1) ELSE 0 END) as male_time_listened,
                SUM(CASE WHEN gn.name LIKE '%Female%' THEN s.length_seconds * COALESCE(p.play_count, 1) ELSE 0 END) as female_time_listened,
                SUM(CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN s.length_seconds * COALESCE(p.play_count, 1) ELSE 0 END) as other_time_listened
            FROM Artist ar
            JOIN Song s ON ar.id = s.artist_id
            {SONG_LINK_JOIN}
            LEFT JOIN Album al ON s.album_id = al.id
            LEFT JOIN Gender gn ON COALESCE(s.override_gender_id, ar.gender_id) = gn.id
            LEFT JOIN song_play_counts p ON s.id = p.song_id
            WHERE ar.country IS NOT NULL AND ar.country != ''
                AND (? IS NULL OR ar.country LIKE '%' || ? || '%')
            GROUP BY ar.country
            ), country_stats AS (
            -- Artists and albums count every artist of the country (albums have no country override), by the
            -- artist's gender, as the Artists and Albums lists filter them; songs, plays and time go by the song's gender
            SELECT scs.*,
                COALESCE(artist_stats.artist_count, 0) as artist_count, COALESCE(artist_stats.male_artist_count, 0) as male_artist_count,
                COALESCE(artist_stats.female_artist_count, 0) as female_artist_count, COALESCE(artist_stats.other_artist_count, 0) as other_artist_count,
                COALESCE(album_stats.album_count, 0) as album_count, COALESCE(album_stats.male_album_count, 0) as male_album_count,
                COALESCE(album_stats.female_album_count, 0) as female_album_count, COALESCE(album_stats.other_album_count, 0) as other_album_count
            FROM song_country_stats scs
            LEFT JOIN (
                SELECT ar.country,
                    COUNT(DISTINCT ar.id) as artist_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN ar.id END) as male_artist_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Female%' THEN ar.id END) as female_artist_count,
                    COUNT(DISTINCT CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN ar.id END) as other_artist_count
                FROM Artist ar
                LEFT JOIN Gender gn ON ar.gender_id = gn.id
                GROUP BY ar.country
            ) artist_stats ON artist_stats.country = scs.country
            LEFT JOIN (
                SELECT ar.country,
                    COUNT(DISTINCT al.id) as album_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN al.id END) as male_album_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Female%' THEN al.id END) as female_album_count,
                    COUNT(DISTINCT CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN al.id END) as other_album_count
                FROM Album al
                JOIN Artist ar ON al.artist_id = ar.id
                LEFT JOIN Gender gn ON ar.gender_id = gn.id
                GROUP BY ar.country
            ) album_stats ON album_stats.country = scs.country
            )
            SELECT country_stats.*,
                CASE WHEN male_artist_count + female_artist_count + other_artist_count > 0
                     THEN CAST(male_artist_count AS REAL) / (male_artist_count + female_artist_count + other_artist_count)
                     ELSE NULL END as male_artist_pct,
                CASE WHEN male_album_count + female_album_count + other_album_count > 0
                     THEN CAST(male_album_count AS REAL) / (male_album_count + female_album_count + other_album_count)
                     ELSE NULL END as male_album_pct,
                CASE WHEN male_song_count + female_song_count + other_song_count > 0
                     THEN CAST(male_song_count AS REAL) / (male_song_count + female_song_count + other_song_count)
                     ELSE NULL END as male_song_pct,
                CASE WHEN male_play_count + female_play_count + other_play_count > 0
                     THEN CAST(male_play_count AS REAL) / (male_play_count + female_play_count + other_play_count)
                     ELSE NULL END as male_play_pct,
                CASE WHEN male_time_listened + female_time_listened + other_time_listened > 0
                     THEN CAST(male_time_listened AS REAL) / (male_time_listened + female_time_listened + other_time_listened)
                     ELSE NULL END as male_time_pct
            FROM country_stats
            ORDER BY """ + " " + sortColumn + " " + sortDirection + nullsHandling
                // Preserve the previous grouped query's country order for tied
                // statistics now that percentages are computed in an outer query.
                + ", country " + ("DESC".equals(sortDirection) ? "DESC" : "ASC");

        List<Object[]> results = jdbcTemplate.query(library.util.LinkedSongSql.apply(sql, combineLinkedSongs()), (rs, rowNum) -> {
            Object[] row = new Object[23];
            row[0] = rs.getString("country");
            row[1] = rs.getInt("play_count");
            row[2] = rs.getInt("vatito_play_count");
            row[3] = rs.getInt("robertlover_play_count");
            row[4] = rs.getLong("time_listened");
            row[5] = rs.getInt("artist_count");
            row[6] = rs.getInt("album_count");
            row[7] = rs.getInt("song_count");
            row[8] = rs.getInt("male_song_count");
            row[9] = rs.getInt("female_song_count");
            row[10] = rs.getInt("other_song_count");
            row[11] = rs.getInt("male_artist_count");
            row[12] = rs.getInt("female_artist_count");
            row[13] = rs.getInt("other_artist_count");
            row[14] = rs.getInt("male_album_count");
            row[15] = rs.getInt("female_album_count");
            row[16] = rs.getInt("other_album_count");
            row[17] = rs.getInt("male_play_count");
            row[18] = rs.getInt("female_play_count");
            row[19] = rs.getInt("other_play_count");
            row[20] = rs.getLong("male_time_listened");
            row[21] = rs.getLong("female_time_listened");
            row[22] = rs.getLong("other_time_listened");
            return row;
        }, name, name);
        
        List<CountryCardDTO> countries = new ArrayList<>();
        for (Object[] row : results) {
            CountryCardDTO dto = new CountryCardDTO();
            dto.setName((String) row[0]);
            dto.setPlayCount((Integer) row[1]);
            dto.setVatitoPlayCount((Integer) row[2]);
            dto.setRobertloverPlayCount((Integer) row[3]);
            dto.setTimeListened((Long) row[4]);
            dto.setTimeListenedFormatted(TimeFormatUtils.formatTime((Long) row[4]));
            dto.setArtistCount((Integer) row[5]);
            dto.setAlbumCount((Integer) row[6]);
            dto.setSongCount((Integer) row[7]);
            dto.setMaleCount((Integer) row[8]);
            dto.setFemaleCount((Integer) row[9]);
            dto.setOtherCount((Integer) row[10]);
            dto.setMaleArtistCount((Integer) row[11]);
            dto.setFemaleArtistCount((Integer) row[12]);
            dto.setOtherArtistCount((Integer) row[13]);
            dto.setMaleAlbumCount((Integer) row[14]);
            dto.setFemaleAlbumCount((Integer) row[15]);
            dto.setOtherAlbumCount((Integer) row[16]);
            dto.setMalePlayCount((Integer) row[17]);
            dto.setFemalePlayCount((Integer) row[18]);
            dto.setOtherPlayCount((Integer) row[19]);
            dto.setMaleTimeListened((Long) row[20]);
            dto.setFemaleTimeListened((Long) row[21]);
            dto.setOtherTimeListened((Long) row[22]);
            countries.add(dto);
        }

        if (!filters.isEmpty()) {
            return new CatalogSliceService(jdbcTemplate, winningPeriodService)
                    .apply(CatalogDetailService.Dimension.COUNTRY, filters, countries, sortBy, sortDir, randomSeed);
        }
        winningPeriodService.populateWinningCounts(
            countries,
            CountryCardDTO::getName,
            CatalogWinningPeriodService.CatalogAttribute.COUNTRY);
        if (CatalogWinningPeriodService.isWinningPeriodSort(sortBy)) {
            CatalogWinningPeriodService.sortByWinningPeriod(countries, sortBy, sortDir, CountryCardDTO::getName);
        }
        
        // Fetch top artist/album/song for all countries on this page
        if (!countries.isEmpty()) {
            populateTopItems(countries);
        }

        return countries;
    }
    
    /**
     * Populates the top artist, album, and song for each country in the list.
     */
    private void populateTopItems(List<CountryCardDTO> countries) {
        List<String> countryNames = countries.stream().map(CountryCardDTO::getName).toList();
        if (countryNames.isEmpty()) return;

        String placeholders = String.join(",", countryNames.stream().map(id -> "?").toList());

        // Query for top artist per country
        String topArtistSql =
            "WITH artist_plays AS ( " +
            "    SELECT " +
            "        ar.country as country, " +
            "        ar.id as artist_id, " +
            "        ar.name as artist_name, " +
            "        ar.gender_id as gender_id, " +
            "        COUNT(*) as play_count, " +
            "        ROW_NUMBER() OVER (PARTITION BY ar.country ORDER BY COUNT(*) DESC) as rn " +
            "    FROM Play p " +
            "    JOIN Song s ON p.song_id = s.id " +
            "    JOIN Artist ar ON s.artist_id = ar.id " +
            "    WHERE ar.country IN (" + placeholders + ") " +
            "    GROUP BY ar.country, ar.id, ar.name, ar.gender_id " +
            ") " +
            "SELECT country, artist_id, artist_name, gender_id FROM artist_plays WHERE rn = 1";

        List<Object[]> artistResults = jdbcTemplate.query(topArtistSql, (rs, rowNum) ->
            new Object[]{rs.getString("country"), rs.getInt("artist_id"), rs.getString("artist_name"),
                        rs.getObject("gender_id") != null ? rs.getInt("gender_id") : null},
            countryNames.toArray()
        );

        // Query for top album per country
        String topAlbumSql =
            "WITH album_plays AS ( " +
            "    SELECT " +
            "        ar.country as country, " +
            "        al.id as album_id, " +
            "        al.name as album_name, " +
            "        ar.name as artist_name, " +
            "        ar.gender_id as gender_id, " +
            "        SUM(p.play_count) as play_count, " +
            "        ROW_NUMBER() OVER (PARTITION BY ar.country ORDER BY SUM(p.play_count) DESC) as rn " +
            "    FROM (SELECT song_id, COUNT(*) AS play_count FROM Play GROUP BY song_id) p " +
            "    JOIN Song s ON p.song_id = s.id " +
            "    JOIN Artist ar ON s.artist_id = ar.id " +
            "    LEFT JOIN Album al ON s.album_id = al.id " +
            "    WHERE al.id IS NOT NULL AND ar.country IN (" + placeholders + ") " +
            "    GROUP BY ar.country, al.id, al.name, ar.name, ar.gender_id " +
            ") " +
            "SELECT country, album_id, album_name, artist_name, gender_id FROM album_plays WHERE rn = 1";

        List<Object[]> albumResults = jdbcTemplate.query(topAlbumSql, (rs, rowNum) ->
            new Object[]{rs.getString("country"), rs.getInt("album_id"), rs.getString("album_name"), rs.getString("artist_name"),
                        rs.getObject("gender_id") != null ? rs.getInt("gender_id") : null},
            countryNames.toArray()
        );

        // Query for top song per country
        String topSongSql =
            "WITH song_plays AS ( " +
            "    SELECT " +
            "        ar.country as country, " +
            "        s.id as song_id, " +
            "        s.name as song_name, " +
            "        ar.name as artist_name, " +
            "        COALESCE(s.override_gender_id, ar.gender_id) as gender_id, " +
            "        SUM(p.play_count) as play_count, " +
            "        ROW_NUMBER() OVER (PARTITION BY ar.country ORDER BY SUM(p.play_count) DESC) as rn " +
            "    FROM (SELECT song_id, COUNT(*) AS play_count FROM Play GROUP BY song_id) p " +
            "    JOIN Song s ON p.song_id = s.id " +
            "    JOIN Artist ar ON s.artist_id = ar.id " +
            "    WHERE ar.country IN (" + placeholders + ") " +
            "    GROUP BY ar.country, s.id, s.name, ar.name, COALESCE(s.override_gender_id, ar.gender_id) " +
            ") " +
            "SELECT country, song_id, song_name, artist_name, gender_id FROM song_plays WHERE rn = 1";

        List<Object[]> songResults = jdbcTemplate.query(topSongSql, (rs, rowNum) ->
            new Object[]{rs.getString("country"), rs.getInt("song_id"), rs.getString("song_name"), rs.getString("artist_name"),
                        rs.getObject("gender_id") != null ? rs.getInt("gender_id") : null},
            countryNames.toArray()
        );

        // Map results to countries
        for (CountryCardDTO ctry : countries) {
            for (Object[] row : artistResults) {
                if (ctry.getName().equals(row[0])) {
                    ctry.setTopArtistId((Integer) row[1]);
                    ctry.setTopArtistName((String) row[2]);
                    ctry.setTopArtistGenderId((Integer) row[3]);
                    break;
                }
            }
            for (Object[] row : albumResults) {
                if (ctry.getName().equals(row[0])) {
                    ctry.setTopAlbumId((Integer) row[1]);
                    ctry.setTopAlbumName((String) row[2]);
                    ctry.setTopAlbumArtistName((String) row[3]);
                    ctry.setTopAlbumGenderId((Integer) row[4]);
                    break;
                }
            }
            for (Object[] row : songResults) {
                if (ctry.getName().equals(row[0])) {
                    ctry.setTopSongId((Integer) row[1]);
                    ctry.setTopSongName((String) row[2]);
                    ctry.setTopSongArtistName((String) row[3]);
                    ctry.setTopSongGenderId((Integer) row[4]);
                    break;
                }
            }
        }
    }

    public long countCountries(String name) {
        String sql = """
            SELECT COUNT(DISTINCT ar.country)
            FROM Artist ar
            WHERE ar.country IS NOT NULL AND ar.country != ''
                AND (? IS NULL OR ar.country LIKE '%' || ? || '%')
            """;
        
        Long count = jdbcTemplate.queryForObject(sql, Long.class, name, name);
        return count != null ? count : 0;
    }
    
    /**
     * Get all distinct countries for dropdown lists.
     */
    public java.util.List<String> getAllCountriesSimple() {
        String sql = "SELECT DISTINCT country FROM Artist WHERE country IS NOT NULL AND country != '' ORDER BY country";
        return jdbcTemplate.queryForList(sql, String.class);
    }
}
