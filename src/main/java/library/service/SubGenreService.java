package library.service;

import library.dto.SubGenreCardDTO;
import library.entity.SubGenre;
import library.repository.SubGenreRepository;
import library.repository.LookupRepository;
import library.util.RandomSortUtils;
import library.util.TimeFormatUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

@Service
public class SubGenreService {
    
    private final SubGenreRepository subGenreRepository;
    private final LookupRepository lookupRepository;
    private final JdbcTemplate jdbcTemplate;
    private final CatalogWinningPeriodService winningPeriodService;
    
    public SubGenreService(SubGenreRepository subGenreRepository, LookupRepository lookupRepository,
            JdbcTemplate jdbcTemplate, CatalogWinningPeriodService winningPeriodService) {
        this.subGenreRepository = subGenreRepository;
        this.lookupRepository = lookupRepository;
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

    
    public List<SubGenreCardDTO> getSubGenres(String name, Integer parentGenreId, String sortBy, String sortDir) {
        return getSubGenres(name, parentGenreId, sortBy, sortDir, null);
    }

    public List<SubGenreCardDTO> getSubGenres(String name, Integer parentGenreId, String sortBy, String sortDir, Integer randomSeed) {
        return getSubGenres(name, parentGenreId, sortBy, sortDir, randomSeed, CatalogFilters.NONE);
    }

    /** With filters, the list narrows to that slice and every card stat is recomputed inside it ({@link CatalogSliceService}). */
    public List<SubGenreCardDTO> getSubGenres(String name, Integer parentGenreId, String sortBy, String sortDir, Integer randomSeed, CatalogFilters filters) {

        // Determine sort direction
        String sortColumn = "sg.name";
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
                case "genre":
                    sortColumn = "g.name";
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
                    sortColumn = RandomSortUtils.sqliteNumericExpression("sg.id", randomSeed);
                    sortDirection = "";
                    nullsHandling = "";
                    break;
                default:
                    sortColumn = "sg.name";
                    nullsHandling = "";
            }
        }

        String sql = """
            SELECT 
                sg.id,
                sg.name,
                sg.parent_genre_id,
                g.name as parent_genre_name,
                CASE WHEN sg.image IS NOT NULL THEN 1 ELSE 0 END as has_image,
                COALESCE(stats.play_count, 0) as play_count,
                COALESCE(stats.vatito_play_count, 0) as vatito_play_count,
                COALESCE(stats.robertlover_play_count, 0) as robertlover_play_count,
                COALESCE(stats.time_listened, 0) as time_listened,
                COALESCE(artist_stats.artist_count, 0) as artist_count,
                COALESCE(album_stats.album_count, 0) as album_count,
                COALESCE(stats.song_count, 0) as song_count,
                COALESCE(stats.male_song_count, 0) as male_song_count,
                COALESCE(stats.female_song_count, 0) as female_song_count,
                COALESCE(stats.other_song_count, 0) as other_song_count,
                COALESCE(artist_stats.male_artist_count, 0) as male_artist_count,
                COALESCE(artist_stats.female_artist_count, 0) as female_artist_count,
                COALESCE(artist_stats.other_artist_count, 0) as other_artist_count,
                COALESCE(album_stats.male_album_count, 0) as male_album_count,
                COALESCE(album_stats.female_album_count, 0) as female_album_count,
                COALESCE(album_stats.other_album_count, 0) as other_album_count,
                COALESCE(stats.male_play_count, 0) as male_play_count,
                COALESCE(stats.female_play_count, 0) as female_play_count,
                COALESCE(stats.other_play_count, 0) as other_play_count,
                COALESCE(stats.male_time_listened, 0) as male_time_listened,
                COALESCE(stats.female_time_listened, 0) as female_time_listened,
                COALESCE(stats.other_time_listened, 0) as other_time_listened,
                CASE WHEN COALESCE(artist_stats.male_artist_count, 0) + COALESCE(artist_stats.female_artist_count, 0) + COALESCE(artist_stats.other_artist_count, 0) > 0 
                     THEN CAST(COALESCE(artist_stats.male_artist_count, 0) AS REAL) / (COALESCE(artist_stats.male_artist_count, 0) + COALESCE(artist_stats.female_artist_count, 0) + COALESCE(artist_stats.other_artist_count, 0)) 
                     ELSE NULL END as male_artist_pct,
                CASE WHEN COALESCE(album_stats.male_album_count, 0) + COALESCE(album_stats.female_album_count, 0) + COALESCE(album_stats.other_album_count, 0) > 0 
                     THEN CAST(COALESCE(album_stats.male_album_count, 0) AS REAL) / (COALESCE(album_stats.male_album_count, 0) + COALESCE(album_stats.female_album_count, 0) + COALESCE(album_stats.other_album_count, 0)) 
                     ELSE NULL END as male_album_pct,
                CASE WHEN COALESCE(stats.male_song_count, 0) + COALESCE(stats.female_song_count, 0) + COALESCE(stats.other_song_count, 0) > 0 
                     THEN CAST(COALESCE(stats.male_song_count, 0) AS REAL) / (COALESCE(stats.male_song_count, 0) + COALESCE(stats.female_song_count, 0) + COALESCE(stats.other_song_count, 0)) 
                     ELSE NULL END as male_song_pct,
                CASE WHEN COALESCE(stats.male_play_count, 0) + COALESCE(stats.female_play_count, 0) + COALESCE(stats.other_play_count, 0) > 0 
                     THEN CAST(COALESCE(stats.male_play_count, 0) AS REAL) / (COALESCE(stats.male_play_count, 0) + COALESCE(stats.female_play_count, 0) + COALESCE(stats.other_play_count, 0)) 
                     ELSE NULL END as male_play_pct,
                CASE WHEN COALESCE(stats.male_time_listened, 0) + COALESCE(stats.female_time_listened, 0) + COALESCE(stats.other_time_listened, 0) > 0 
                     THEN CAST(COALESCE(stats.male_time_listened, 0) AS REAL) / (COALESCE(stats.male_time_listened, 0) + COALESCE(stats.female_time_listened, 0) + COALESCE(stats.other_time_listened, 0)) 
                     ELSE NULL END as male_time_pct
            FROM SubGenre sg
            JOIN Genre g ON sg.parent_genre_id = g.id
            LEFT JOIN (
                SELECT 
                    COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id)) as effective_subgenre_id,
                    COUNT(DISTINCT p.id) as play_count,
                    COUNT(DISTINCT CASE WHEN p.account = 'vatito' THEN p.id END) as vatito_play_count,
                    COUNT(DISTINCT CASE WHEN p.account = 'robertlover' THEN p.id END) as robertlover_play_count,
                    SUM(s.length_seconds) as time_listened,
                    COUNT(DISTINCT {SONG_KEY}) as song_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN {SONG_KEY} END) as male_song_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Female%' THEN {SONG_KEY} END) as female_song_count,
                    COUNT(DISTINCT CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN {SONG_KEY} END) as other_song_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN p.id END) as male_play_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Female%' THEN p.id END) as female_play_count,
                    COUNT(DISTINCT CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN p.id END) as other_play_count,
                    SUM(CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN s.length_seconds ELSE 0 END) as male_time_listened,
                    SUM(CASE WHEN gn.name LIKE '%Female%' THEN s.length_seconds ELSE 0 END) as female_time_listened,
                    SUM(CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN s.length_seconds ELSE 0 END) as other_time_listened
                FROM Song s
                JOIN Artist ar ON s.artist_id = ar.id
                {SONG_LINK_JOIN}
                LEFT JOIN Album al ON s.album_id = al.id
                LEFT JOIN Gender gn ON COALESCE(s.override_gender_id, ar.gender_id) = gn.id
                LEFT JOIN Play p ON s.id = p.song_id
                WHERE COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id)) IS NOT NULL
                GROUP BY effective_subgenre_id
            ) stats ON sg.id = stats.effective_subgenre_id
            -- Artists count by their own attribute and albums by the album cascade, both by the artist's gender,
            -- as the Artists and Albums lists filter them; songs, plays and time above go by the song cascade
            LEFT JOIN (
                SELECT ar.subgenre_id as owner_id,
                    COUNT(DISTINCT ar.id) as artist_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN ar.id END) as male_artist_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Female%' THEN ar.id END) as female_artist_count,
                    COUNT(DISTINCT CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN ar.id END) as other_artist_count
                FROM Artist ar
                LEFT JOIN Gender gn ON ar.gender_id = gn.id
                WHERE ar.subgenre_id IS NOT NULL
                GROUP BY owner_id
            ) artist_stats ON sg.id = artist_stats.owner_id
            LEFT JOIN (
                SELECT COALESCE(al.override_subgenre_id, ar.subgenre_id) as owner_id,
                    COUNT(DISTINCT al.id) as album_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN al.id END) as male_album_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Female%' THEN al.id END) as female_album_count,
                    COUNT(DISTINCT CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN al.id END) as other_album_count
                FROM Album al
                JOIN Artist ar ON al.artist_id = ar.id
                LEFT JOIN Gender gn ON ar.gender_id = gn.id
                WHERE COALESCE(al.override_subgenre_id, ar.subgenre_id) IS NOT NULL
                GROUP BY owner_id
            ) album_stats ON sg.id = album_stats.owner_id
            WHERE (? IS NULL OR sg.name LIKE '%' || ? || '%')
              AND (? IS NULL OR sg.parent_genre_id = ?)
            ORDER BY """ + " " + sortColumn + " " + sortDirection + nullsHandling;

        List<Object[]> results = jdbcTemplate.query(library.util.LinkedSongSql.apply(sql, combineLinkedSongs()), (rs, rowNum) -> {
            Object[] row = new Object[27];
            row[0] = rs.getInt("id");
            row[1] = rs.getString("name");
            row[2] = rs.getInt("parent_genre_id");
            row[3] = rs.getString("parent_genre_name");
            row[4] = rs.getInt("has_image");
            row[5] = rs.getInt("play_count");
            row[6] = rs.getInt("vatito_play_count");
            row[7] = rs.getInt("robertlover_play_count");
            row[8] = rs.getLong("time_listened");
            row[9] = rs.getInt("artist_count");
            row[10] = rs.getInt("album_count");
            row[11] = rs.getInt("song_count");
            row[12] = rs.getInt("male_song_count");
            row[13] = rs.getInt("female_song_count");
            row[14] = rs.getInt("other_song_count");
            row[15] = rs.getInt("male_artist_count");
            row[16] = rs.getInt("female_artist_count");
            row[17] = rs.getInt("other_artist_count");
            row[18] = rs.getInt("male_album_count");
            row[19] = rs.getInt("female_album_count");
            row[20] = rs.getInt("other_album_count");
            row[21] = rs.getInt("male_play_count");
            row[22] = rs.getInt("female_play_count");
            row[23] = rs.getInt("other_play_count");
            row[24] = rs.getLong("male_time_listened");
            row[25] = rs.getLong("female_time_listened");
            row[26] = rs.getLong("other_time_listened");
            return row;
        }, name, name, parentGenreId, parentGenreId);
        
        List<SubGenreCardDTO> subGenres = new ArrayList<>();
        for (Object[] row : results) {
            SubGenreCardDTO dto = new SubGenreCardDTO();
            dto.setId((Integer) row[0]);
            dto.setName((String) row[1]);
            dto.setParentGenreId((Integer) row[2]);
            dto.setParentGenreName((String) row[3]);
            dto.setHasImage(((Integer) row[4]) == 1);
            dto.setPlayCount((Integer) row[5]);
            dto.setVatitoPlayCount((Integer) row[6]);
            dto.setRobertloverPlayCount((Integer) row[7]);
            dto.setTimeListened((Long) row[8]);
            dto.setTimeListenedFormatted(TimeFormatUtils.formatTime((Long) row[8]));
            dto.setArtistCount((Integer) row[9]);
            dto.setAlbumCount((Integer) row[10]);
            dto.setSongCount((Integer) row[11]);
            dto.setMaleCount((Integer) row[12]);
            dto.setFemaleCount((Integer) row[13]);
            dto.setOtherCount((Integer) row[14]);
            dto.setMaleArtistCount((Integer) row[15]);
            dto.setFemaleArtistCount((Integer) row[16]);
            dto.setOtherArtistCount((Integer) row[17]);
            dto.setMaleAlbumCount((Integer) row[18]);
            dto.setFemaleAlbumCount((Integer) row[19]);
            dto.setOtherAlbumCount((Integer) row[20]);
            dto.setMalePlayCount((Integer) row[21]);
            dto.setFemalePlayCount((Integer) row[22]);
            dto.setOtherPlayCount((Integer) row[23]);
            dto.setMaleTimeListened((Long) row[24]);
            dto.setFemaleTimeListened((Long) row[25]);
            dto.setOtherTimeListened((Long) row[26]);
            subGenres.add(dto);
        }

        if (!filters.isEmpty()) {
            return new CatalogSliceService(jdbcTemplate, winningPeriodService)
                    .apply(CatalogDetailService.Dimension.SUBGENRE, filters, subGenres, sortBy, sortDir, randomSeed);
        }
        winningPeriodService.populateWinningCounts(
            subGenres,
            SubGenreCardDTO::getId,
            CatalogWinningPeriodService.CatalogAttribute.SUBGENRE);
        if (CatalogWinningPeriodService.isWinningPeriodSort(sortBy)) {
            CatalogWinningPeriodService.sortByWinningPeriod(subGenres, sortBy, sortDir, SubGenreCardDTO::getName);
        }

        // Fetch top artist/album/song for all subgenres on this page
        if (!subGenres.isEmpty()) {
            populateTopItems(subGenres);
        }

        return subGenres;
    }
    
    /**
     * Populates the top artist, album, and song for each subgenre in the list.
     */
    private void populateTopItems(List<SubGenreCardDTO> subGenres) {
        List<Integer> subGenreIds = subGenres.stream().map(SubGenreCardDTO::getId).toList();
        if (subGenreIds.isEmpty()) return;

        String placeholders = String.join(",", subGenreIds.stream().map(id -> "?").toList());

        // Query for top artist per subgenre
        String topArtistSql =
            "WITH artist_plays AS ( " +
            "    SELECT " +
            "        COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id)) as subgenre_id, " +
            "        ar.id as artist_id, " +
            "        ar.name as artist_name, " +
            "        ar.gender_id as gender_id, " +
            "        SUM(p.play_count) as play_count, " +
            "        ROW_NUMBER() OVER (PARTITION BY COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id)) ORDER BY SUM(p.play_count) DESC) as rn " +
            "    FROM (SELECT song_id, COUNT(*) AS play_count FROM Play GROUP BY song_id) p " +
            "    JOIN Song s ON p.song_id = s.id " +
            "    JOIN Artist ar ON s.artist_id = ar.id " +
            "    LEFT JOIN Album al ON s.album_id = al.id " +
            "    WHERE COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id)) IN (" + placeholders + ") " +
            "    GROUP BY subgenre_id, ar.id, ar.name, ar.gender_id " +
            ") " +
            "SELECT subgenre_id, artist_id, artist_name, gender_id FROM artist_plays WHERE rn = 1";

        List<Object[]> artistResults = jdbcTemplate.query(topArtistSql, (rs, rowNum) ->
            new Object[]{rs.getInt("subgenre_id"), rs.getInt("artist_id"), rs.getString("artist_name"),
                        rs.getObject("gender_id") != null ? rs.getInt("gender_id") : null},
            subGenreIds.toArray()
        );

        // Query for top album per subgenre
        String topAlbumSql =
            "WITH album_plays AS ( " +
            "    SELECT " +
            "        COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id)) as subgenre_id, " +
            "        al.id as album_id, " +
            "        al.name as album_name, " +
            "        ar.name as artist_name, " +
            "        ar.gender_id as gender_id, " +
            "        SUM(p.play_count) as play_count, " +
            "        ROW_NUMBER() OVER (PARTITION BY COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id)) ORDER BY SUM(p.play_count) DESC) as rn " +
            "    FROM (SELECT song_id, COUNT(*) AS play_count FROM Play GROUP BY song_id) p " +
            "    JOIN Song s ON p.song_id = s.id " +
            "    JOIN Artist ar ON s.artist_id = ar.id " +
            "    LEFT JOIN Album al ON s.album_id = al.id " +
            "    WHERE al.id IS NOT NULL AND COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id)) IN (" + placeholders + ") " +
            "    GROUP BY subgenre_id, al.id, al.name, ar.name, ar.gender_id " +
            ") " +
            "SELECT subgenre_id, album_id, album_name, artist_name, gender_id FROM album_plays WHERE rn = 1";

        List<Object[]> albumResults = jdbcTemplate.query(topAlbumSql, (rs, rowNum) ->
            new Object[]{rs.getInt("subgenre_id"), rs.getInt("album_id"), rs.getString("album_name"), rs.getString("artist_name"),
                        rs.getObject("gender_id") != null ? rs.getInt("gender_id") : null},
            subGenreIds.toArray()
        );

        // Query for top song per subgenre
        String topSongSql =
            "WITH song_plays AS ( " +
            "    SELECT " +
            "        COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id)) as subgenre_id, " +
            "        s.id as song_id, " +
            "        s.name as song_name, " +
            "        ar.name as artist_name, " +
            "        COALESCE(s.override_gender_id, ar.gender_id) as gender_id, " +
            "        SUM(p.play_count) as play_count, " +
            "        ROW_NUMBER() OVER (PARTITION BY COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id)) ORDER BY SUM(p.play_count) DESC) as rn " +
            "    FROM (SELECT song_id, COUNT(*) AS play_count FROM Play GROUP BY song_id) p " +
            "    JOIN Song s ON p.song_id = s.id " +
            "    JOIN Artist ar ON s.artist_id = ar.id " +
            "    LEFT JOIN Album al ON s.album_id = al.id " +
            "    WHERE COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id)) IN (" + placeholders + ") " +
            "    GROUP BY subgenre_id, s.id, s.name, ar.name, COALESCE(s.override_gender_id, ar.gender_id) " +
            ") " +
            "SELECT subgenre_id, song_id, song_name, artist_name, gender_id FROM song_plays WHERE rn = 1";

        List<Object[]> songResults = jdbcTemplate.query(topSongSql, (rs, rowNum) ->
            new Object[]{rs.getInt("subgenre_id"), rs.getInt("song_id"), rs.getString("song_name"), rs.getString("artist_name"),
                        rs.getObject("gender_id") != null ? rs.getInt("gender_id") : null},
            subGenreIds.toArray()
        );

        Map<Integer, Object[]> artistBySubGenreId = artistResults.stream()
            .collect(Collectors.toMap(row -> (Integer) row[0], row -> row));
        Map<Integer, Object[]> albumBySubGenreId = albumResults.stream()
            .collect(Collectors.toMap(row -> (Integer) row[0], row -> row));
        Map<Integer, Object[]> songBySubGenreId = songResults.stream()
            .collect(Collectors.toMap(row -> (Integer) row[0], row -> row));

        for (SubGenreCardDTO sg : subGenres) {
            Object[] artistRow = artistBySubGenreId.get(sg.getId());
            if (artistRow != null) {
                sg.setTopArtistId((Integer) artistRow[1]);
                sg.setTopArtistName((String) artistRow[2]);
                sg.setTopArtistGenderId((Integer) artistRow[3]);
            }

            Object[] albumRow = albumBySubGenreId.get(sg.getId());
            if (albumRow != null) {
                sg.setTopAlbumId((Integer) albumRow[1]);
                sg.setTopAlbumName((String) albumRow[2]);
                sg.setTopAlbumArtistName((String) albumRow[3]);
                sg.setTopAlbumGenderId((Integer) albumRow[4]);
            }

            Object[] songRow = songBySubGenreId.get(sg.getId());
            if (songRow != null) {
                sg.setTopSongId((Integer) songRow[1]);
                sg.setTopSongName((String) songRow[2]);
                sg.setTopSongArtistName((String) songRow[3]);
                sg.setTopSongGenderId((Integer) songRow[4]);
            }
        }
    }

    public long countSubGenres(String name, Integer parentGenreId) {
        String sql = """
            SELECT COUNT(*)
            FROM SubGenre sg
            WHERE (? IS NULL OR sg.name LIKE '%' || ? || '%')
              AND (? IS NULL OR sg.parent_genre_id = ?)
            """;
        
        Long count = jdbcTemplate.queryForObject(sql, Long.class, name, name, parentGenreId, parentGenreId);
        return count != null ? count : 0;
    }

    public SubGenre createSubGenre(SubGenre subGenre) {
        return subGenreRepository.save(subGenre);
    }

    public byte[] getSubGenreImage(Integer id) {
        String sql = "SELECT image FROM SubGenre WHERE id = ?";
        try {
            return jdbcTemplate.queryForObject(sql, (rs, rowNum) -> rs.getBytes("image"), id);
        } catch (Exception e) {
            return null;
        }
    }

    public Map<Integer, String> getGenres() {
        return lookupRepository.getAllGenres();
    }
    
    public Map<Integer, String> getSubGenres() {
        return lookupRepository.getAllSubGenres();
    }

    /**
     * Get all subgenres as simple id/name maps for dropdown lists.
     */
    public java.util.List<java.util.Map<String, Object>> getAllSubGenresSimple() {
        String sql = "SELECT id, name FROM SubGenre ORDER BY name";
        return jdbcTemplate.queryForList(sql);
    }
}
