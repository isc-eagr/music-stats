package library.service;

import library.dto.GenreCardDTO;
import library.entity.Genre;
import library.repository.GenreRepository;
import library.util.RandomSortUtils;
import library.util.TimeFormatUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;

@Service
public class GenreService {
    
    private final GenreRepository genreRepository;
    private final JdbcTemplate jdbcTemplate;
    private final CatalogWinningPeriodService winningPeriodService;
    
    public GenreService(GenreRepository genreRepository,
            JdbcTemplate jdbcTemplate, CatalogWinningPeriodService winningPeriodService) {
        this.genreRepository = genreRepository;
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

    
    public List<GenreCardDTO> getGenres(String name, String sortBy, String sortDir) {
        return getGenres(name, sortBy, sortDir, null);
    }

    public List<GenreCardDTO> getGenres(String name, String sortBy, String sortDir, Integer randomSeed) {
        return getGenres(name, sortBy, sortDir, randomSeed, CatalogFilters.NONE);
    }

    /** With filters, the list narrows to that slice and every card stat is recomputed inside it ({@link CatalogSliceService}). */
    public List<GenreCardDTO> getGenres(String name, String sortBy, String sortDir, Integer randomSeed, CatalogFilters filters) {

        // Determine sort direction
        String sortColumn = "g.name";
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
                    sortColumn = RandomSortUtils.sqliteNumericExpression("g.id", randomSeed);
                    sortDirection = "";
                    nullsHandling = "";
                    break;
                default:
                    sortColumn = "g.name";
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
            )
            SELECT 
                g.id,
                g.name,
                CASE WHEN g.image IS NOT NULL THEN 1 ELSE 0 END as has_image,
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
            FROM Genre g
            LEFT JOIN (
                SELECT 
                    COALESCE(s.override_genre_id, COALESCE(al.override_genre_id, ar.genre_id)) as effective_genre_id,
                    SUM(COALESCE(p.play_count, 0)) as play_count,
                    SUM(COALESCE(p.vatito_play_count, 0)) as vatito_play_count,
                    SUM(COALESCE(p.robertlover_play_count, 0)) as robertlover_play_count,
                    SUM(s.length_seconds * COALESCE(p.play_count, 1)) as time_listened,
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
                FROM Song s
                JOIN Artist ar ON s.artist_id = ar.id
                {SONG_LINK_JOIN}
                LEFT JOIN Album al ON s.album_id = al.id
                LEFT JOIN Gender gn ON COALESCE(s.override_gender_id, ar.gender_id) = gn.id
                LEFT JOIN song_play_counts p ON s.id = p.song_id
                WHERE COALESCE(s.override_genre_id, COALESCE(al.override_genre_id, ar.genre_id)) IS NOT NULL
                GROUP BY effective_genre_id
            ) stats ON g.id = stats.effective_genre_id
            LEFT JOIN (
                SELECT 
                    ar.genre_id,
                    COUNT(DISTINCT ar.id) as artist_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN ar.id END) as male_artist_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Female%' THEN ar.id END) as female_artist_count,
                    COUNT(DISTINCT CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN ar.id END) as other_artist_count
                FROM Artist ar
                LEFT JOIN Gender gn ON ar.gender_id = gn.id
                WHERE ar.genre_id IS NOT NULL
                GROUP BY ar.genre_id
            ) artist_stats ON g.id = artist_stats.genre_id
            LEFT JOIN (
                SELECT 
                    COALESCE(al.override_genre_id, ar.genre_id) as effective_genre_id,
                    COUNT(DISTINCT al.id) as album_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN al.id END) as male_album_count,
                    COUNT(DISTINCT CASE WHEN gn.name LIKE '%Female%' THEN al.id END) as female_album_count,
                    COUNT(DISTINCT CASE WHEN gn.name IS NOT NULL AND gn.name NOT LIKE '%Male%' AND gn.name NOT LIKE '%Female%' THEN al.id END) as other_album_count
                FROM Album al
                JOIN Artist ar ON al.artist_id = ar.id
                LEFT JOIN Gender gn ON ar.gender_id = gn.id
                WHERE COALESCE(al.override_genre_id, ar.genre_id) IS NOT NULL
                GROUP BY effective_genre_id
            ) album_stats ON g.id = album_stats.effective_genre_id
            WHERE (? IS NULL OR g.name LIKE '%' || ? || '%')
            ORDER BY """ + " " + sortColumn + " " + sortDirection + nullsHandling;

        List<Object[]> results = jdbcTemplate.query(library.util.LinkedSongSql.apply(sql, combineLinkedSongs()), (rs, rowNum) -> {
            Object[] row = new Object[25];
            row[0] = rs.getInt("id");
            row[1] = rs.getString("name");
            row[2] = rs.getInt("has_image");
            row[3] = rs.getInt("play_count");
            row[4] = rs.getInt("vatito_play_count");
            row[5] = rs.getInt("robertlover_play_count");
            row[6] = rs.getLong("time_listened");
            row[7] = rs.getInt("artist_count");
            row[8] = rs.getInt("album_count");
            row[9] = rs.getInt("song_count");
            row[10] = rs.getInt("male_song_count");
            row[11] = rs.getInt("female_song_count");
            row[12] = rs.getInt("other_song_count");
            row[13] = rs.getInt("male_artist_count");
            row[14] = rs.getInt("female_artist_count");
            row[15] = rs.getInt("other_artist_count");
            row[16] = rs.getInt("male_album_count");
            row[17] = rs.getInt("female_album_count");
            row[18] = rs.getInt("other_album_count");
            row[19] = rs.getInt("male_play_count");
            row[20] = rs.getInt("female_play_count");
            row[21] = rs.getInt("other_play_count");
            row[22] = rs.getLong("male_time_listened");
            row[23] = rs.getLong("female_time_listened");
            row[24] = rs.getLong("other_time_listened");
            return row;
        }, name, name);
        
        List<GenreCardDTO> genres = new ArrayList<>();
        for (Object[] row : results) {
            GenreCardDTO dto = new GenreCardDTO();
            dto.setId((Integer) row[0]);
            dto.setName((String) row[1]);
            dto.setHasImage(((Integer) row[2]) == 1);
            dto.setPlayCount((Integer) row[3]);
            dto.setVatitoPlayCount((Integer) row[4]);
            dto.setRobertloverPlayCount((Integer) row[5]);
            dto.setTimeListened((Long) row[6]);
            dto.setTimeListenedFormatted(TimeFormatUtils.formatTime((Long) row[6]));
            dto.setArtistCount((Integer) row[7]);
            dto.setAlbumCount((Integer) row[8]);
            dto.setSongCount((Integer) row[9]);
            dto.setMaleCount((Integer) row[10]);
            dto.setFemaleCount((Integer) row[11]);
            dto.setOtherCount((Integer) row[12]);
            dto.setMaleArtistCount((Integer) row[13]);
            dto.setFemaleArtistCount((Integer) row[14]);
            dto.setOtherArtistCount((Integer) row[15]);
            dto.setMaleAlbumCount((Integer) row[16]);
            dto.setFemaleAlbumCount((Integer) row[17]);
            dto.setOtherAlbumCount((Integer) row[18]);
            dto.setMalePlayCount((Integer) row[19]);
            dto.setFemalePlayCount((Integer) row[20]);
            dto.setOtherPlayCount((Integer) row[21]);
            dto.setMaleTimeListened((Long) row[22]);
            dto.setFemaleTimeListened((Long) row[23]);
            dto.setOtherTimeListened((Long) row[24]);
            genres.add(dto);
        }

        if (!filters.isEmpty()) {
            return new CatalogSliceService(jdbcTemplate, winningPeriodService)
                    .apply(CatalogDetailService.Dimension.GENRE, filters, genres, sortBy, sortDir, randomSeed);
        }
        winningPeriodService.populateWinningCounts(
            genres,
            GenreCardDTO::getId,
            CatalogWinningPeriodService.CatalogAttribute.GENRE);
        if (CatalogWinningPeriodService.isWinningPeriodSort(sortBy)) {
            CatalogWinningPeriodService.sortByWinningPeriod(genres, sortBy, sortDir, GenreCardDTO::getName);
        }
        
        TopItems.populate(jdbcTemplate, genres, CatalogWinningPeriodService.CatalogAttribute.GENRE);

        return genres;
    }

    public long countGenres(String name) {
        String sql = """
            SELECT COUNT(*)
            FROM Genre g
            WHERE (? IS NULL OR g.name LIKE '%' || ? || '%')
            """;
        
        Long count = jdbcTemplate.queryForObject(sql, Long.class, name, name);
        return count != null ? count : 0;
    }

    public Genre createGenre(Genre genre) {
        return genreRepository.save(genre);
    }
    
    public byte[] getGenreImage(Integer id) {
        String sql = "SELECT image FROM Genre WHERE id = ?";
        try {
            return jdbcTemplate.queryForObject(sql, (rs, rowNum) -> rs.getBytes("image"), id);
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * Get all genres as simple id/name maps for dropdown lists.
     */
    public java.util.List<java.util.Map<String, Object>> getAllGenresSimple() {
        String sql = "SELECT id, name FROM Genre ORDER BY name";
        return jdbcTemplate.queryForList(sql);
    }
}
