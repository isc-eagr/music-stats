package library.service;

import library.dto.GenderCardDTO;
import library.repository.LookupRepository;
import library.util.RandomSortUtils;
import library.util.TimeFormatUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Service
public class GenderService {
    
    private final LookupRepository lookupRepository;
    private final JdbcTemplate jdbcTemplate;
    private final CatalogWinningPeriodService winningPeriodService;
    
    public GenderService(LookupRepository lookupRepository, JdbcTemplate jdbcTemplate,
            CatalogWinningPeriodService winningPeriodService) {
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

    
    public List<GenderCardDTO> getGenders(String name, String sortBy, String sortDir) {
        return getGenders(name, sortBy, sortDir, null);
    }

    public List<GenderCardDTO> getGenders(String name, String sortBy, String sortDir, Integer randomSeed) {

        // Determine sort direction
        String sortColumn = "g.name";
        String sortDirection = "desc".equalsIgnoreCase(sortDir) ? "DESC" : "ASC";
        
        if (sortBy != null) {
            switch (sortBy.toLowerCase()) {
                case "plays":
                    sortColumn = "play_count";
                    break;
                case "primary_plays":
                    sortColumn = "vatito_play_count";
                    break;
                case "legacy_plays":
                    sortColumn = "robertlover_play_count";
                    break;
                case "time":
                    sortColumn = "time_listened";
                    break;
                case "artists":
                    sortColumn = "artist_count";
                    break;
                case "songs":
                    sortColumn = "song_count";
                    break;
                case "albums":
                    sortColumn = "album_count";
                    break;
                case "random":
                    sortColumn = RandomSortUtils.sqliteNumericExpression("g.id", randomSeed);
                    sortDirection = "";
                    break;
                default:
                    sortColumn = "g.name";
            }
        }
        
        // Plays are counted per song first, so the gender aggregation works on one row per
        // song instead of one row per play. An unplayed song still adds its length once.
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
                COALESCE(stats.play_count, 0) as play_count,
                COALESCE(stats.vatito_play_count, 0) as vatito_play_count,
                COALESCE(stats.robertlover_play_count, 0) as robertlover_play_count,
                COALESCE(stats.time_listened, 0) as time_listened,
                COALESCE(owners.artist_count, 0) as artist_count,
                COALESCE(owners.album_count, 0) as album_count,
                COALESCE(stats.song_count, 0) as song_count
            FROM Gender g
            LEFT JOIN (
                SELECT
                    COALESCE(s.override_gender_id, ar.gender_id) as effective_gender_id,
                    SUM(COALESCE(p.play_count, 0)) as play_count,
                    SUM(COALESCE(p.vatito_play_count, 0)) as vatito_play_count,
                    SUM(COALESCE(p.robertlover_play_count, 0)) as robertlover_play_count,
                    SUM(s.length_seconds * COALESCE(p.play_count, 1)) as time_listened,
                    COUNT(DISTINCT {SONG_KEY}) as song_count
                FROM Song s
                JOIN Artist ar ON s.artist_id = ar.id
                {SONG_LINK_JOIN}
                LEFT JOIN song_play_counts p ON s.id = p.song_id
                WHERE COALESCE(s.override_gender_id, ar.gender_id) IS NOT NULL
                GROUP BY effective_gender_id
            ) stats ON g.id = stats.effective_gender_id
            -- Artists and albums go by the artist's own gender (albums have no gender override), as the Artists and
            -- Albums lists filter them; songs and plays above go by the song's, override first
            LEFT JOIN (
                SELECT ar.gender_id,
                    COUNT(*) as artist_count,
                    (SELECT COUNT(*) FROM Album al JOIN Artist a2 ON a2.id = al.artist_id WHERE a2.gender_id = ar.gender_id) as album_count
                FROM Artist ar
                WHERE ar.gender_id IS NOT NULL
                GROUP BY ar.gender_id
            ) owners ON g.id = owners.gender_id
            WHERE (? IS NULL OR g.name LIKE '%' || ? || '%')
            ORDER BY """ + " " + sortColumn + " " + sortDirection;
        
        List<Object[]> results = jdbcTemplate.query(library.util.LinkedSongSql.apply(sql, combineLinkedSongs()), (rs, rowNum) -> {
            Object[] row = new Object[9];
            row[0] = rs.getInt("id");
            row[1] = rs.getString("name");
            row[2] = rs.getInt("play_count");
            row[3] = rs.getInt("vatito_play_count");
            row[4] = rs.getInt("robertlover_play_count");
            row[5] = rs.getLong("time_listened");
            row[6] = rs.getInt("artist_count");
            row[7] = rs.getInt("album_count");
            row[8] = rs.getInt("song_count");
            return row;
        }, name, name);
        
        List<GenderCardDTO> genders = new ArrayList<>();
        for (Object[] row : results) {
            GenderCardDTO dto = new GenderCardDTO();
            dto.setId((Integer) row[0]);
            dto.setName((String) row[1]);
            dto.setPlayCount((Integer) row[2]);
            dto.setVatitoPlayCount((Integer) row[3]);
            dto.setRobertloverPlayCount((Integer) row[4]);
            dto.setTimeListened((Long) row[5]);
            dto.setTimeListenedFormatted(TimeFormatUtils.formatTime((Long) row[5]));
            dto.setArtistCount((Integer) row[6]);
            dto.setAlbumCount((Integer) row[7]);
            dto.setSongCount((Integer) row[8]);
            genders.add(dto);
        }

        winningPeriodService.populateWinningCounts(
            genders,
            GenderCardDTO::getId,
            CatalogWinningPeriodService.CatalogAttribute.GENDER);
        if (CatalogWinningPeriodService.isWinningPeriodSort(sortBy)) {
            CatalogWinningPeriodService.sortByWinningPeriod(genders, sortBy, sortDir, GenderCardDTO::getName);
        }
        
        // Fetch top artist/album/song for all genders on this page
        if (!genders.isEmpty()) {
            populateTopItems(genders);
        }

        return genders;
    }
    
    /**
     * Populates the top artist, album, and song for each gender in the list.
     */
    private void populateTopItems(List<GenderCardDTO> genders) {
        List<Integer> genderIds = genders.stream().map(GenderCardDTO::getId).toList();
        if (genderIds.isEmpty()) return;

        String placeholders = String.join(",", genderIds.stream().map(id -> "?").toList());

        // Query for top artist per gender
        String topArtistSql =
            "WITH artist_plays AS ( " +
            "    SELECT " +
            "        COALESCE(s.override_gender_id, ar.gender_id) as gender_id, " +
            "        ar.id as artist_id, " +
            "        ar.name as artist_name, " +
            "        SUM(p.play_count) as play_count, " +
            "        ROW_NUMBER() OVER (PARTITION BY COALESCE(s.override_gender_id, ar.gender_id) ORDER BY SUM(p.play_count) DESC) as rn " +
            "    FROM (SELECT song_id, COUNT(*) AS play_count FROM Play GROUP BY song_id) p " +
            "    JOIN Song s ON p.song_id = s.id " +
            "    JOIN Artist ar ON s.artist_id = ar.id " +
            "    WHERE COALESCE(s.override_gender_id, ar.gender_id) IN (" + placeholders + ") " +
            "    GROUP BY gender_id, ar.id, ar.name " +
            ") " +
            "SELECT gender_id, artist_id, artist_name FROM artist_plays WHERE rn = 1";

        List<Object[]> artistResults = jdbcTemplate.query(topArtistSql, (rs, rowNum) ->
            new Object[]{rs.getInt("gender_id"), rs.getInt("artist_id"), rs.getString("artist_name")},
            genderIds.toArray()
        );

        // Query for top album per gender
        String topAlbumSql =
            "WITH album_plays AS ( " +
            "    SELECT " +
            "        COALESCE(s.override_gender_id, ar.gender_id) as gender_id, " +
            "        al.id as album_id, " +
            "        al.name as album_name, " +
            "        ar.name as artist_name, " +
            "        ar.gender_id as artist_gender_id, " +
            "        SUM(p.play_count) as play_count, " +
            "        ROW_NUMBER() OVER (PARTITION BY COALESCE(s.override_gender_id, ar.gender_id) ORDER BY SUM(p.play_count) DESC) as rn " +
            "    FROM (SELECT song_id, COUNT(*) AS play_count FROM Play GROUP BY song_id) p " +
            "    JOIN Song s ON p.song_id = s.id " +
            "    JOIN Artist ar ON s.artist_id = ar.id " +
            "    LEFT JOIN Album al ON s.album_id = al.id " +
            "    WHERE al.id IS NOT NULL AND COALESCE(s.override_gender_id, ar.gender_id) IN (" + placeholders + ") " +
            "    GROUP BY gender_id, al.id, al.name, ar.name, ar.gender_id " +
            ") " +
            "SELECT gender_id, album_id, album_name, artist_name, artist_gender_id FROM album_plays WHERE rn = 1";

        List<Object[]> albumResults = jdbcTemplate.query(topAlbumSql, (rs, rowNum) ->
            new Object[]{rs.getInt("gender_id"), rs.getInt("album_id"), rs.getString("album_name"), rs.getString("artist_name"),
                        rs.getObject("artist_gender_id") != null ? rs.getInt("artist_gender_id") : null},
            genderIds.toArray()
        );

        // Query for top song per gender
        String topSongSql =
            "WITH song_plays AS ( " +
            "    SELECT " +
            "        COALESCE(s.override_gender_id, ar.gender_id) as gender_id, " +
            "        s.id as song_id, " +
            "        s.name as song_name, " +
            "        ar.name as artist_name, " +
            "        ar.gender_id as artist_gender_id, " +
            "        SUM(p.play_count) as play_count, " +
            "        ROW_NUMBER() OVER (PARTITION BY COALESCE(s.override_gender_id, ar.gender_id) ORDER BY SUM(p.play_count) DESC) as rn " +
            "    FROM (SELECT song_id, COUNT(*) AS play_count FROM Play GROUP BY song_id) p " +
            "    JOIN Song s ON p.song_id = s.id " +
            "    JOIN Artist ar ON s.artist_id = ar.id " +
            "    WHERE COALESCE(s.override_gender_id, ar.gender_id) IN (" + placeholders + ") " +
            "    GROUP BY gender_id, s.id, s.name, ar.name, ar.gender_id " +
            ") " +
            "SELECT gender_id, song_id, song_name, artist_name, artist_gender_id FROM song_plays WHERE rn = 1";

        List<Object[]> songResults = jdbcTemplate.query(topSongSql, (rs, rowNum) ->
            new Object[]{rs.getInt("gender_id"), rs.getInt("song_id"), rs.getString("song_name"), rs.getString("artist_name"),
                        rs.getObject("artist_gender_id") != null ? rs.getInt("artist_gender_id") : null},
            genderIds.toArray()
        );

        // Map results to genders
        for (GenderCardDTO gnd : genders) {
            for (Object[] row : artistResults) {
                if (gnd.getId().equals(row[0])) {
                    gnd.setTopArtistId((Integer) row[1]);
                    gnd.setTopArtistName((String) row[2]);
                    break;
                }
            }
            for (Object[] row : albumResults) {
                if (gnd.getId().equals(row[0])) {
                    gnd.setTopAlbumId((Integer) row[1]);
                    gnd.setTopAlbumName((String) row[2]);
                    gnd.setTopAlbumArtistName((String) row[3]);
                    gnd.setTopAlbumGenderId((Integer) row[4]);
                    break;
                }
            }
            for (Object[] row : songResults) {
                if (gnd.getId().equals(row[0])) {
                    gnd.setTopSongId((Integer) row[1]);
                    gnd.setTopSongName((String) row[2]);
                    gnd.setTopSongArtistName((String) row[3]);
                    gnd.setTopSongGenderId((Integer) row[4]);
                    break;
                }
            }
        }
    }

    public long countGenders(String name) {
        String sql = """
            SELECT COUNT(*)
            FROM Gender g
            WHERE (? IS NULL OR g.name LIKE '%' || ? || '%')
            """;
        
        Long count = jdbcTemplate.queryForObject(sql, Long.class, name, name);
        return count != null ? count : 0;
    }
    
    public Map<Integer, String> getAllGenders() {
        return lookupRepository.getAllGenders();
    }
    
    /**
     * Get all genders as simple id/name maps for dropdown lists.
     */
    public java.util.List<java.util.Map<String, Object>> getAllGendersSimple() {
        String sql = "SELECT id, name FROM gender ORDER BY name";
        return jdbcTemplate.queryForList(sql);
    }
}
