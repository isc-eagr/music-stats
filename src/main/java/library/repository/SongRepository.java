package library.repository;

import library.dto.CatalogBreakdownCounts;
import library.dto.SongStatsQuery;
import library.dto.SongStatsRow;
import library.util.RandomSortUtils;
import library.util.SqlFilterHelper;
import library.util.ArtistFilterMode;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@Repository
public class SongRepository {
    private final JdbcTemplate jdbcTemplate;

    public SongRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public boolean existsByArtistAndName(Integer artistId, String name) {
        if (artistId == null || name == null || name.isBlank()) {
            return false;
        }
        return Boolean.TRUE.equals(jdbcTemplate.queryForObject("""
                SELECT EXISTS(SELECT 1 FROM Song WHERE artist_id = ? AND name = ?)
                """, Boolean.class, artistId, name));
    }

    public List<SongStatsRow> findSongsWithStats(SongStatsQuery query) {
        String name = query.name();
        List<Integer> artistName = query.artistName();
        List<Integer> featuredArtistIds = query.featuredArtistIds();
        String albumName = query.albumName();
        List<Integer> genreIds = query.genreIds();
        String genreMode = query.genreMode();
        List<Integer> subgenreIds = query.subgenreIds();
        String subgenreMode = query.subgenreMode();
        List<Integer> languageIds = query.languageIds();
        String languageMode = query.languageMode();
        List<Integer> genderIds = query.genderIds();
        String genderMode = query.genderMode();
        List<Integer> ethnicityIds = query.ethnicityIds();
        String ethnicityMode = query.ethnicityMode();
        List<String> countries = query.countries();
        String countryMode = query.countryMode();
        List<Integer> tagIds = query.tagIds();
        String tagMode = query.tagMode();
        List<String> accounts = query.accounts();
        String accountMode = query.accountMode();
        String releaseDate = query.releaseDate();
        String releaseDateFrom = query.releaseDateFrom();
        String releaseDateTo = query.releaseDateTo();
        String releaseDateMode = query.releaseDateMode();
        String firstListenedDate = query.firstListenedDate();
        String firstListenedDateFrom = query.firstListenedDateFrom();
        String firstListenedDateTo = query.firstListenedDateTo();
        String firstListenedDateMode = query.firstListenedDateMode();
        String lastListenedDate = query.lastListenedDate();
        String lastListenedDateFrom = query.lastListenedDateFrom();
        String lastListenedDateTo = query.lastListenedDateTo();
        String lastListenedDateMode = query.lastListenedDateMode();
        String listenedDateFrom = query.listenedDateFrom();
        String listenedDateTo = query.listenedDateTo();
        String organized = query.organized();
        Integer imageCountMin = query.imageCountMin();
        Integer imageCountMax = query.imageCountMax();
        String hasFeaturedArtists = query.hasFeaturedArtists();
        String isBand = query.isBand();
        String isSingle = query.isSingle();
        String itunesIdsJson = query.itunesIdsJson();
        String inItunes = query.inItunes();
        Integer ageMin = query.ageMin();
        Integer ageMax = query.ageMax();
        Integer ageAtReleaseMin = query.ageAtReleaseMin();
        Integer ageAtReleaseMax = query.ageAtReleaseMax();
        String birthDate = query.birthDate();
        String birthDateFrom = query.birthDateFrom();
        String birthDateTo = query.birthDateTo();
        String birthDateMode = query.birthDateMode();
        String deathDate = query.deathDate();
        String deathDateFrom = query.deathDateFrom();
        String deathDateTo = query.deathDateTo();
        String deathDateMode = query.deathDateMode();
        Integer playCountMin = query.playCountMin();
        Integer playCountMax = query.playCountMax();
        Integer trackNumber = query.trackNumber();
        String trackNumberMode = query.trackNumberMode();
        Integer lengthMin = query.lengthMin();
        Integer lengthMax = query.lengthMax();
        String lengthMode = query.lengthMode();
        Integer weeklyChartPeak = query.weeklyChartPeak();
        String weeklyChartPeakMode = query.weeklyChartPeakMode();
        Integer weeklyChartWeeks = query.weeklyChartWeeks();
        Integer weeklyChartPeakWeeks = query.weeklyChartPeakWeeks();
        String weeklyChartPeakWeeksMode = query.weeklyChartPeakWeeksMode();
        String weeklyChartDateFrom = query.weeklyChartDateFrom();
        String weeklyChartDateTo = query.weeklyChartDateTo();
        String weeklyChartSeason = query.weeklyChartSeason();
        Integer trlPeak = query.trlPeak();
        String trlPeakMode = query.trlPeakMode();
        Integer trlDays = query.trlDays();
        Integer trlDaysAtPeak = query.trlDaysAtPeak();
        String trlDaysAtPeakMode = query.trlDaysAtPeakMode();
        String trlDateFrom = query.trlDateFrom();
        String trlDateTo = query.trlDateTo();
        Integer vatosCuntdownPeak = query.vatosCuntdownPeak();
        String vatosCuntdownPeakMode = query.vatosCuntdownPeakMode();
        Integer vatosCuntdownDays = query.vatosCuntdownDays();
        Integer vatosCuntdownDaysAtPeak = query.vatosCuntdownDaysAtPeak();
        String vatosCuntdownDaysAtPeakMode = query.vatosCuntdownDaysAtPeakMode();
        String vatosCuntdownDateFrom = query.vatosCuntdownDateFrom();
        String vatosCuntdownDateTo = query.vatosCuntdownDateTo();
        Integer billboardPeak = query.billboardPeak();
        String billboardPeakMode = query.billboardPeakMode();
        Integer billboardWeeks = query.billboardWeeks();
        Integer billboardWeeksAtPeak = query.billboardWeeksAtPeak();
        String billboardWeeksAtPeakMode = query.billboardWeeksAtPeakMode();
        String billboardDateFrom = query.billboardDateFrom();
        String billboardDateTo = query.billboardDateTo();
        Integer seasonalChartPeak = query.seasonalChartPeak();
        Integer seasonalChartSeasons = query.seasonalChartSeasons();
        String seasonalChartDateFrom = query.seasonalChartDateFrom();
        String seasonalChartDateTo = query.seasonalChartDateTo();
        String seasonalChartSeason = query.seasonalChartSeason();
        Integer yearlyChartPeak = query.yearlyChartPeak();
        Integer yearlyChartYears = query.yearlyChartYears();
        String yearlyChartDateFrom = query.yearlyChartDateFrom();
        String yearlyChartDateTo = query.yearlyChartDateTo();
        String sortBy = query.sortBy();
        String sortDirection = query.sortDirection();
        String sortBy2 = query.sortBy2();
        String sortDirection2 = query.sortDirection2();
        String sortBy3 = query.sortBy3();
        String sortDirection3 = query.sortDirection3();
        int limit = query.limit();
        int offset = query.offset();
        boolean includeExpensiveStats = query.includeExpensiveStats();
        List<Integer> songIdsFilter = query.songIdsFilter();
        // Build account filter subquery for the play_stats join
        StringBuilder accountFilterClause = new StringBuilder();
        List<Object> accountParams = new ArrayList<>();
        if (accounts != null && !accounts.isEmpty() && "includes".equalsIgnoreCase(accountMode)) {
            accountFilterClause.append(" AND p.account IN (");
            for (int i = 0; i < accounts.size(); i++) {
                if (i > 0) accountFilterClause.append(",");
                accountFilterClause.append("?");
                accountParams.add(accounts.get(i));
            }
            accountFilterClause.append(")");
        } else if (accounts != null && !accounts.isEmpty() && "excludes".equalsIgnoreCase(accountMode)) {
            accountFilterClause.append(" AND p.account NOT IN (");
            for (int i = 0; i < accounts.size(); i++) {
                if (i > 0) accountFilterClause.append(",");
                accountFilterClause.append("?");
                accountParams.add(accounts.get(i));
            }
            accountFilterClause.append(")");
        }
        
        // Build listened date filter for the play_stats subquery
        StringBuilder listenedDateFilterClause = new StringBuilder();
        List<Object> listenedDateParams = new ArrayList<>();
        if (listenedDateFrom != null && !listenedDateFrom.isEmpty()) {
            listenedDateFilterClause.append(" AND DATE(p.play_date) >= DATE(?)");
            listenedDateParams.add(listenedDateFrom);
        }
        if (listenedDateTo != null && !listenedDateTo.isEmpty()) {
            listenedDateFilterClause.append(" AND DATE(p.play_date) <= DATE(?)");
            listenedDateParams.add(listenedDateTo);
        }

        StringBuilder playStatsSongFilterClause = new StringBuilder();
        List<Object> playStatsSongParams = new ArrayList<>();
        if (songIdsFilter != null && !songIdsFilter.isEmpty()) {
            String placeholders = String.join(",", songIdsFilter.stream().map(id -> "?").toList());
            playStatsSongFilterClause.append(" AND p.song_id IN (").append(placeholders).append(") ");
            playStatsSongParams.addAll(songIdsFilter);
        }
        
        StringBuilder sql = new StringBuilder();
        sql.append("""
            SELECT 
                s.id,
                s.name,
                ar.name as artist_name,
                ar.id as artist_id,
                alb.name as album_name,
                s.album_id,
                COALESCE(s.override_genre_id, alb.override_genre_id, ar.genre_id) as genre_id,
                COALESCE(g_override.name, g_album.name, g_artist.name) as genre_name,
                COALESCE(s.override_subgenre_id, alb.override_subgenre_id, ar.subgenre_id) as subgenre_id,
                COALESCE(sg_override.name, sg_album.name, sg_artist.name) as subgenre_name,
                COALESCE(s.override_language_id, alb.override_language_id, ar.language_id) as language_id,
                COALESCE(l_override.name, l_album.name, l_artist.name) as language_name,
                COALESCE(s.override_ethnicity_id, ar.ethnicity_id) as ethnicity_id,
                e.name as ethnicity_name,
                CAST(strftime('%Y', COALESCE(s.release_date, alb.release_date)) AS TEXT) as release_year,
                COALESCE(s.release_date, alb.release_date) as release_date,
                s.length_seconds,
                CASE WHEN s.single_cover IS NOT NULL OR EXISTS (SELECT 1 FROM SongImage WHERE song_id = s.id) THEN 1 ELSE 0 END as has_image,
                gender.name as gender_name,
                COALESCE(s.override_gender_id, ar.gender_id) as gender_id,
                COALESCE(play_stats.play_count, 0) as play_count,
                COALESCE(play_stats.vatito_play_count, 0) as vatito_play_count,
                COALESCE(play_stats.robertlover_play_count, 0) as robertlover_play_count,
                COALESCE(s.length_seconds * play_stats.play_count, 0) as time_listened,
                play_stats.first_listened,
                play_stats.last_listened,
                COALESCE(play_stats.days_listened, 0) as days_listened,
                COALESCE(play_stats.weeks_listened, 0) as weeks_listened,
                COALESCE(play_stats.months_listened, 0) as months_listened,
                COALESCE(play_stats.years_listened, 0) as years_listened,
                ar.country as country,
                s.organized,
                CASE WHEN alb.image IS NOT NULL OR EXISTS (SELECT 1 FROM AlbumImage ai WHERE ai.album_id = alb.id) THEN 1 ELSE 0 END as album_has_image,
                s.is_single,
                ar.birth_date,
                ar.death_date,
                ((CASE WHEN s.single_cover IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM SongImage WHERE song_id = s.id)) as image_count,
                """);
        if (includeExpensiveStats) {
            sql.append("""
                (SELECT MIN(b.peak_position) FROM billboard_hot100_debut b WHERE b.song_id = s.id) as billboard_peak,
                (SELECT MAX(b.weeks_on_chart) FROM billboard_hot100_debut b WHERE b.song_id = s.id) as billboard_weeks,
                (SELECT MAX(b.weeks_at_peak) FROM billboard_hot100_debut b WHERE b.song_id = s.id) as billboard_weeks_at_peak,
                (SELECT MIN(ce.position) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id = s.id AND c.chart_type = 'song' AND c.period_type = 'seasonal') as seasonal_chart_peak,
                (SELECT COUNT(DISTINCT ce.chart_date) FROM trl_chart_entry ce INNER JOIN trl_debut td ON td.id = ce.debut_id WHERE td.song_id = s.id) as trl_days,
                (SELECT COUNT(DISTINCT ce2.chart_date) FROM trl_chart_entry ce2 INNER JOIN trl_debut td2 ON td2.id = ce2.debut_id WHERE td2.song_id = s.id AND ce2.position = (SELECT MIN(ce3.position) FROM trl_chart_entry ce3 INNER JOIN trl_debut td3 ON td3.id = ce3.debut_id WHERE td3.song_id = s.id)) as trl_days_at_peak,
                (SELECT MIN(ce.position) FROM trl_chart_entry ce INNER JOIN trl_debut td ON td.id = ce.debut_id WHERE td.song_id = s.id) as trl_peak,
                (SELECT COUNT(DISTINCT e.chart_date) FROM vatos_cuntdown_entry e WHERE e.song_id = s.id AND e.is_close_call = 0) as vatos_cuntdown_days,
                (SELECT COUNT(DISTINCT e2.chart_date) FROM vatos_cuntdown_entry e2 WHERE e2.song_id = s.id AND e2.is_close_call = 0 AND e2.position = (SELECT MIN(e3.position) FROM vatos_cuntdown_entry e3 WHERE e3.song_id = s.id AND e3.is_close_call = 0)) as vatos_cuntdown_days_at_peak,
                (SELECT MIN(e.position) FROM vatos_cuntdown_entry e WHERE e.song_id = s.id AND e.is_close_call = 0) as vatos_cuntdown_peak,
                (SELECT MIN(ce.position) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id = s.id AND c.chart_type = 'song' AND c.period_type = 'weekly') as weekly_chart_peak,
                (SELECT COUNT(DISTINCT c.id) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id = s.id AND c.chart_type = 'song' AND c.period_type = 'weekly') as weekly_chart_weeks,
                (SELECT MIN(ce.position) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id = s.id AND c.chart_type = 'song' AND c.period_type = 'yearly') as yearly_chart_peak,
                (SELECT c.period_start_date FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id = s.id AND c.chart_type = 'song' AND c.period_type = 'weekly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id = s.id AND c2.chart_type = 'song' AND c2.period_type = 'weekly') ORDER BY c.period_start_date ASC LIMIT 1) as weekly_chart_peak_start_date,
                (SELECT c.period_start_date FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id = s.id AND c.chart_type = 'song' AND c.period_type = 'seasonal' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id = s.id AND c2.chart_type = 'song' AND c2.period_type = 'seasonal') ORDER BY c.period_start_date ASC LIMIT 1) as seasonal_chart_peak_start_date,
                (SELECT c.period_key FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id = s.id AND c.chart_type = 'song' AND c.period_type = 'seasonal' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id = s.id AND c2.chart_type = 'song' AND c2.period_type = 'seasonal') ORDER BY c.period_start_date ASC LIMIT 1) as seasonal_chart_peak_period,
                (SELECT c.period_key FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id = s.id AND c.chart_type = 'song' AND c.period_type = 'yearly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id = s.id AND c2.chart_type = 'song' AND c2.period_type = 'yearly') ORDER BY c.period_start_date ASC LIMIT 1) as yearly_chart_peak_period,
                (SELECT COUNT(*) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id = s.id AND c.chart_type = 'song' AND c.period_type = 'weekly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id = s.id AND c2.chart_type = 'song' AND c2.period_type = 'weekly')) as weekly_chart_peak_weeks,
                (SELECT COUNT(*) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id = s.id AND c.chart_type = 'song' AND c.period_type = 'seasonal' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id = s.id AND c2.chart_type = 'song' AND c2.period_type = 'seasonal')) as seasonal_chart_peak_seasons,
                (SELECT COUNT(*) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id = s.id AND c.chart_type = 'song' AND c.period_type = 'yearly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id = s.id AND c2.chart_type = 'song' AND c2.period_type = 'yearly')) as yearly_chart_peak_years,
                """);
        } else {
            sql.append("""
                NULL as billboard_peak,
                NULL as billboard_weeks,
                NULL as billboard_weeks_at_peak,
                NULL as seasonal_chart_peak,
                NULL as trl_days,
                NULL as trl_days_at_peak,
                NULL as trl_peak,
                NULL as vatos_cuntdown_days,
                NULL as vatos_cuntdown_days_at_peak,
                NULL as vatos_cuntdown_peak,
                NULL as weekly_chart_peak,
                NULL as weekly_chart_weeks,
                NULL as yearly_chart_peak,
                NULL as weekly_chart_peak_start_date,
                NULL as seasonal_chart_peak_start_date,
                NULL as seasonal_chart_peak_period,
                NULL as yearly_chart_peak_period,
                NULL as weekly_chart_peak_weeks,
                NULL as seasonal_chart_peak_seasons,
                NULL as yearly_chart_peak_years,
                """);
        }
        sql.append("""
                COALESCE(fac.featured_artist_count, 0) as featured_artist_count,
                CASE WHEN ar.birth_date IS NOT NULL AND COALESCE(s.release_date, alb.release_date) IS NOT NULL THEN CAST((julianday(COALESCE(s.release_date, alb.release_date)) - julianday(ar.birth_date)) / 365.25 AS INTEGER) ELSE NULL END as age_at_release,
                s.track_number
            FROM Song s
            LEFT JOIN Artist ar ON s.artist_id = ar.id
            LEFT JOIN Gender gender ON COALESCE(s.override_gender_id, ar.gender_id) = gender.id
            LEFT JOIN Album alb ON s.album_id = alb.id
            LEFT JOIN Genre g_override ON s.override_genre_id = g_override.id
            LEFT JOIN Genre g_album ON alb.override_genre_id = g_album.id
            LEFT JOIN Genre g_artist ON ar.genre_id = g_artist.id
            LEFT JOIN SubGenre sg_override ON s.override_subgenre_id = sg_override.id
            LEFT JOIN SubGenre sg_album ON alb.override_subgenre_id = sg_album.id
            LEFT JOIN SubGenre sg_artist ON ar.subgenre_id = sg_artist.id
            LEFT JOIN Language l_override ON s.override_language_id = l_override.id
            LEFT JOIN Language l_album ON alb.override_language_id = l_album.id
            LEFT JOIN Language l_artist ON ar.language_id = l_artist.id
            LEFT JOIN Ethnicity e ON COALESCE(s.override_ethnicity_id, ar.ethnicity_id) = e.id
            LEFT JOIN (SELECT song_id, COUNT(*) as featured_artist_count FROM SongFeaturedArtist GROUP BY song_id) fac ON fac.song_id = s.id
            """);
        
        // Use INNER JOIN when account filter is includes mode or when listened date filter is applied
        boolean hasListenedDateFilter = (listenedDateFrom != null && !listenedDateFrom.isEmpty()) || 
                                        (listenedDateTo != null && !listenedDateTo.isEmpty());
        String playStatsJoinType = ((accounts != null && !accounts.isEmpty() && "includes".equalsIgnoreCase(accountMode)) || hasListenedDateFilter) ? "INNER JOIN" : "LEFT JOIN";
        sql.append(playStatsJoinType).append(""" 
             (
                SELECT 
                    p.song_id,
                    COUNT(*) as play_count,
                    SUM(CASE WHEN p.account = 'vatito' THEN 1 ELSE 0 END) as vatito_play_count,
                    SUM(CASE WHEN p.account = 'robertlover' THEN 1 ELSE 0 END) as robertlover_play_count,
                    """);
        if (includeExpensiveStats) {
            sql.append("""
                    COUNT(DISTINCT DATE(p.play_date)) as days_listened,
                    COUNT(DISTINCT strftime('%Y-%W', p.play_date)) as weeks_listened,
                    COUNT(DISTINCT strftime('%Y-%m', p.play_date)) as months_listened,
                    COUNT(DISTINCT strftime('%Y', p.play_date)) as years_listened,
                    """);
        } else {
            sql.append("""
                    0 as days_listened,
                    0 as weeks_listened,
                    0 as months_listened,
                    0 as years_listened,
                    """);
        }
        sql.append("""
                    MIN(p.play_date) as first_listened,
                    MAX(p.play_date) as last_listened
                FROM Play p
                WHERE 1=1 """);
        sql.append(accountFilterClause);
        sql.append(listenedDateFilterClause);
        sql.append(playStatsSongFilterClause);
        sql.append("""
                GROUP BY p.song_id
            ) play_stats ON play_stats.song_id = s.id
            WHERE 1=1
            """);
        
        List<Object> params = new ArrayList<>();
        // Add account params only once now (play_stats subquery)
        params.addAll(accountParams);
        // Add listened date params
        params.addAll(listenedDateParams);
        // Add song-id params for the play_stats subquery before outer WHERE params.
        params.addAll(playStatsSongParams);

        if (songIdsFilter != null && !songIdsFilter.isEmpty()) {
            String placeholders = String.join(",", songIdsFilter.stream().map(id -> "?").toList());
            sql.append(" AND s.id IN (").append(placeholders).append(") ");
            params.addAll(songIdsFilter);
        }
        
        // Name filters with accent-insensitive search
        if (name != null && !name.trim().isEmpty()) {
            sql.append(" AND ").append(library.util.StringNormalizer.sqlNormalizeColumn("s.name")).append(" LIKE ?");
            params.add("%" + library.util.StringNormalizer.normalizeForSearch(name) + "%");
        }
        
        ArtistFilterMode.appendSqlFilter(sql, params, "ar.id", artistName);

        appendFeaturedArtistFilter(sql, params, featuredArtistIds);
        
        // Album name filter
        if (albumName != null && !albumName.trim().isEmpty()) {
            sql.append(" AND ").append(library.util.StringNormalizer.sqlNormalizeColumn("alb.name")).append(" LIKE ?");
            params.add("%" + library.util.StringNormalizer.normalizeForSearch(albumName) + "%");
        }
        
        // Genre filter (song -> album -> artist inheritance)
        if (genreMode != null) {
            String placeholders = genreIds != null ? String.join(",", genreIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(genreMode)) {
                sql.append(" AND (s.override_genre_id IS NULL AND (alb.override_genre_id IS NULL AND ar.genre_id IS NULL))");
            } else if ("isnotnull".equals(genreMode)) {
                sql.append(" AND (s.override_genre_id IS NOT NULL OR alb.override_genre_id IS NOT NULL OR ar.genre_id IS NOT NULL)");
            } else if (genreIds != null && !genreIds.isEmpty()) {
                if ("includes".equals(genreMode)) {
                    sql.append(" AND ((s.override_genre_id IN (").append(placeholders).append(") ) OR (s.override_genre_id IS NULL AND ((alb.override_genre_id IN (").append(placeholders).append(") ) OR (alb.override_genre_id IS NULL AND ar.genre_id IN (").append(placeholders).append(") ))))");
                    params.addAll(genreIds);
                    params.addAll(genreIds);
                    params.addAll(genreIds);
                } else if ("excludes".equals(genreMode)) {
                    sql.append(" AND (COALESCE(s.override_genre_id, alb.override_genre_id, ar.genre_id) NOT IN (").append(placeholders).append(") OR COALESCE(s.override_genre_id, alb.override_genre_id, ar.genre_id) IS NULL)");
                    params.addAll(genreIds);
                }
            }
        }
        
        // Subgenre filter (song -> album -> artist)
        if (subgenreMode != null) {
            String placeholders = subgenreIds != null ? String.join(",", subgenreIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(subgenreMode)) {
                sql.append(" AND (s.override_subgenre_id IS NULL AND (alb.override_subgenre_id IS NULL AND ar.subgenre_id IS NULL))");
            } else if ("isnotnull".equals(subgenreMode)) {
                sql.append(" AND (s.override_subgenre_id IS NOT NULL OR alb.override_subgenre_id IS NOT NULL OR ar.subgenre_id IS NOT NULL)");
            } else if (subgenreIds != null && !subgenreIds.isEmpty()) {
                if ("includes".equals(subgenreMode)) {
                    sql.append(" AND ((s.override_subgenre_id IN (").append(placeholders).append(") ) OR (s.override_subgenre_id IS NULL AND ((alb.override_subgenre_id IN (").append(placeholders).append(") ) OR (alb.override_subgenre_id IS NULL AND ar.subgenre_id IN (").append(placeholders).append(") ))))");
                    params.addAll(subgenreIds);
                    params.addAll(subgenreIds);
                    params.addAll(subgenreIds);
                } else if ("excludes".equals(subgenreMode)) {
                    sql.append(" AND (COALESCE(s.override_subgenre_id, alb.override_subgenre_id, ar.subgenre_id) NOT IN (").append(placeholders).append(") OR COALESCE(s.override_subgenre_id, alb.override_subgenre_id, ar.subgenre_id) IS NULL)");
                    params.addAll(subgenreIds);
                }
            }
        }
        
        // Language filter (song -> album -> artist)
        if (languageMode != null) {
            String placeholders = languageIds != null ? String.join(",", languageIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(languageMode)) {
                sql.append(" AND (s.override_language_id IS NULL AND (alb.override_language_id IS NULL AND ar.language_id IS NULL))");
            } else if ("isnotnull".equals(languageMode)) {
                sql.append(" AND (s.override_language_id IS NOT NULL OR alb.override_language_id IS NOT NULL OR ar.language_id IS NOT NULL)");
            } else if (languageIds != null && !languageIds.isEmpty()) {
                if ("includes".equals(languageMode)) {
                    sql.append(" AND ((s.override_language_id IN (").append(placeholders).append(") ) OR (s.override_language_id IS NULL AND ((alb.override_language_id IN (").append(placeholders).append(") ) OR (alb.override_language_id IS NULL AND ar.language_id IN (").append(placeholders).append(") ))))");
                    params.addAll(languageIds);
                    params.addAll(languageIds);
                    params.addAll(languageIds);
                } else if ("excludes".equals(languageMode)) {
                    sql.append(" AND (COALESCE(s.override_language_id, alb.override_language_id, ar.language_id) NOT IN (").append(placeholders).append(") OR COALESCE(s.override_language_id, alb.override_language_id, ar.language_id) IS NULL)");
                    params.addAll(languageIds);
                }
            }
        }
        
        // Gender filter (song -> artist, no album override)
        if (genderMode != null) {
            String placeholders = genderIds != null ? String.join(",", genderIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(genderMode)) {
                sql.append(" AND (s.override_gender_id IS NULL AND ar.gender_id IS NULL)");
            } else if ("isnotnull".equals(genderMode)) {
                sql.append(" AND (s.override_gender_id IS NOT NULL OR ar.gender_id IS NOT NULL)");
            } else if (genderIds != null && !genderIds.isEmpty()) {
                if ("includes".equals(genderMode)) {
                    sql.append(" AND ((s.override_gender_id IN (").append(placeholders).append(") ) OR (s.override_gender_id IS NULL AND ar.gender_id IN (").append(placeholders).append(") ))");
                    params.addAll(genderIds);
                    params.addAll(genderIds);
                } else if ("excludes".equals(genderMode)) {
                    sql.append(" AND (COALESCE(s.override_gender_id, ar.gender_id) NOT IN (").append(placeholders).append(") OR COALESCE(s.override_gender_id, ar.gender_id) IS NULL)");
                    params.addAll(genderIds);
                }
            }
        }
        
        // Ethnicity filter (song -> artist)
        if (ethnicityMode != null) {
            String placeholders = ethnicityIds != null ? String.join(",", ethnicityIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(ethnicityMode)) {
                sql.append(" AND (s.override_ethnicity_id IS NULL AND ar.ethnicity_id IS NULL)");
            } else if ("isnotnull".equals(ethnicityMode)) {
                sql.append(" AND (s.override_ethnicity_id IS NOT NULL OR ar.ethnicity_id IS NOT NULL)");
            } else if (ethnicityIds != null && !ethnicityIds.isEmpty()) {
                if ("includes".equals(ethnicityMode)) {
                    sql.append(" AND ((s.override_ethnicity_id IN (").append(placeholders).append(") ) OR (s.override_ethnicity_id IS NULL AND ar.ethnicity_id IN (").append(placeholders).append(") ))");
                    params.addAll(ethnicityIds);
                    params.addAll(ethnicityIds);
                } else if ("excludes".equals(ethnicityMode)) {
                    sql.append(" AND (COALESCE(s.override_ethnicity_id, ar.ethnicity_id) NOT IN (").append(placeholders).append(") OR COALESCE(s.override_ethnicity_id, ar.ethnicity_id) IS NULL)");
                    params.addAll(ethnicityIds);
                }
            }
        }
        
        // Country filter (artist only)
        if (countryMode != null) {
            if ("isnull".equals(countryMode)) {
                sql.append(" AND ar.country IS NULL");
            } else if ("isnotnull".equals(countryMode)) {
                sql.append(" AND ar.country IS NOT NULL");
            } else if (countries != null && !countries.isEmpty()) {
                String placeholders = String.join(",", countries.stream().map(c -> "?").toList());
                if ("includes".equals(countryMode)) {
                    sql.append(" AND ar.country IN (").append(placeholders).append(")");
                    params.addAll(countries);
                } else if ("excludes".equals(countryMode)) {
                    sql.append(" AND (ar.country NOT IN (").append(placeholders).append(") OR ar.country IS NULL)");
                    params.addAll(countries);
                }
            }
        }

        // Tag filter
        SqlFilterHelper.appendTagFilter(sql, params, "s.id", "SongTag", "song_id", tagIds, tagMode);
        
        // Release date filter
        if (releaseDate != null && !releaseDate.trim().isEmpty() && releaseDateMode != null) {
            switch (releaseDateMode) {
                case "exact" -> {
                    sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) = DATE(?)");
                    params.add(releaseDate);
                }
                case "gt" -> {
                    sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) > DATE(?)");
                    params.add(releaseDate);
                }
                case "lt" -> {
                    sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) < DATE(?)");
                    params.add(releaseDate);
                }
                case "gte" -> {
                    sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) >= DATE(?)");
                    params.add(releaseDate);
                }
                case "lte" -> {
                    sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) <= DATE(?)");
                    params.add(releaseDate);
                }
            }
        }
        
        // Between date filter
        if ("between".equals(releaseDateMode) && releaseDateFrom != null && !releaseDateFrom.trim().isEmpty()
                && releaseDateTo != null && !releaseDateTo.trim().isEmpty()) {
            sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) >= DATE(?) AND DATE(COALESCE(s.release_date, alb.release_date)) <= DATE(?)");
            params.add(releaseDateFrom);
            params.add(releaseDateTo);
        }
        if ("isnull".equals(releaseDateMode)) {
            sql.append(" AND COALESCE(s.release_date, alb.release_date) IS NULL");
        } else if ("isnotnull".equals(releaseDateMode)) {
            sql.append(" AND COALESCE(s.release_date, alb.release_date) IS NOT NULL");
        }
        
        // First listened date filter
        if (firstListenedDate != null && !firstListenedDate.trim().isEmpty() && firstListenedDateMode != null) {
            switch (firstListenedDateMode) {
                case "exact" -> {
                    sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id = s.id)) = DATE(?)");
                    params.add(firstListenedDate);
                }
                case "gte" -> {
                    sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id = s.id)) >= DATE(?)");
                    params.add(firstListenedDate);
                }
                case "lte" -> {
                    sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id = s.id)) <= DATE(?)");
                    params.add(firstListenedDate);
                }
            }
        }
        
        // First listened between filter
        if ("between".equals(firstListenedDateMode) && firstListenedDateFrom != null && !firstListenedDateFrom.trim().isEmpty()
                && firstListenedDateTo != null && !firstListenedDateTo.trim().isEmpty()) {
            sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id = s.id)) >= DATE(?) AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id = s.id)) <= DATE(?)");
            params.add(firstListenedDateFrom);
            params.add(firstListenedDateTo);
        }
        
        // Last listened date filter
        if (lastListenedDate != null && !lastListenedDate.trim().isEmpty() && lastListenedDateMode != null) {
            switch (lastListenedDateMode) {
                case "exact" -> {
                    sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id = s.id)) = DATE(?)");
                    params.add(lastListenedDate);
                }
                case "gte" -> {
                    sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id = s.id)) >= DATE(?)");
                    params.add(lastListenedDate);
                }
                case "lte" -> {
                    sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id = s.id)) <= DATE(?)");
                    params.add(lastListenedDate);
                }
            }
        }
        
        // Last listened between filter
        if ("between".equals(lastListenedDateMode) && lastListenedDateFrom != null && !lastListenedDateFrom.trim().isEmpty()
                && lastListenedDateTo != null && !lastListenedDateTo.trim().isEmpty()) {
            sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id = s.id)) >= DATE(?) AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id = s.id)) <= DATE(?)");
            params.add(lastListenedDateFrom);
            params.add(lastListenedDateTo);
        }
        
        // Organized filter
        if (organized != null && !organized.isEmpty()) {
            if ("true".equalsIgnoreCase(organized)) {
                sql.append(" AND s.organized = 1 ");
            } else if ("false".equalsIgnoreCase(organized)) {
                sql.append(" AND (s.organized = 0 OR s.organized IS NULL) ");
            }
        }
        
        // Image Count filter (counts primary image + gallery images)
        if (imageCountMin != null) {
            sql.append(" AND ((CASE WHEN s.single_cover IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM SongImage WHERE song_id = s.id)) >= ? ");
            params.add(imageCountMin);
        }
        if (imageCountMax != null) {
            sql.append(" AND ((CASE WHEN s.single_cover IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM SongImage WHERE song_id = s.id)) <= ? ");
            params.add(imageCountMax);
        }
        
        // Play count filter
        if (playCountMin != null) {
            sql.append(" AND COALESCE(play_stats.play_count, 0) >= ? ");
            params.add(playCountMin);
        }
        if (playCountMax != null) {
            sql.append(" AND COALESCE(play_stats.play_count, 0) <= ? ");
            params.add(playCountMax);
        }

        // Track number filter
        if (trackNumberMode != null && !trackNumberMode.isEmpty()) {
            if ("isnull".equalsIgnoreCase(trackNumberMode)) {
                sql.append(" AND s.track_number IS NULL ");
            } else if ("isnotnull".equalsIgnoreCase(trackNumberMode)) {
                sql.append(" AND s.track_number IS NOT NULL ");
            } else if (trackNumber != null) {
                sql.append(" AND s.track_number = ? ");
                params.add(trackNumber);
            }
        } else if (trackNumber != null) {
            sql.append(" AND s.track_number = ? ");
            params.add(trackNumber);
        }
        
        // Has Featured Artists filter
        if (hasFeaturedArtists != null && !hasFeaturedArtists.isEmpty()) {
            if ("true".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND EXISTS (SELECT 1 FROM SongFeaturedArtist sfa WHERE sfa.song_id = s.id) ");
            } else if ("false".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND NOT EXISTS (SELECT 1 FROM SongFeaturedArtist sfa WHERE sfa.song_id = s.id) ");
            }
        }
        
        // Is Band filter (from artist)
        if (isBand != null && !isBand.isEmpty()) {
            if ("true".equalsIgnoreCase(isBand)) {
                sql.append(" AND ar.is_band = 1 ");
            } else if ("false".equalsIgnoreCase(isBand)) {
                sql.append(" AND ar.is_band = 0 ");
            }
        }
        
        // iTunes filter (pre-computed ID set via json_each)
        SqlFilterHelper.appendItunesIdFilter(sql, params, "s.id", itunesIdsJson, inItunes);
        
        // Is Single filter
        if (isSingle != null && !isSingle.isEmpty()) {
            if ("true".equalsIgnoreCase(isSingle)) {
                sql.append(" AND s.is_single = 1 ");
            } else if ("false".equalsIgnoreCase(isSingle)) {
                sql.append(" AND s.is_single = 0 ");
            }
        }
        
        // Age filter (artist's current age, or age at death if deceased)
        if (ageMin != null || ageMax != null) {
            String ageExpr = "CAST((julianday(COALESCE(ar.death_date, DATE('now'))) - julianday(ar.birth_date)) / 365.25 AS INTEGER)";
            if (ageMin != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND ").append(ageExpr).append(" >= ? ");
                params.add(ageMin);
            }
            if (ageMax != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND ").append(ageExpr).append(" <= ? ");
                params.add(ageMax);
            }
        }
        
        // Age at Release filter (artist's age when song was released)
        if (ageAtReleaseMin != null || ageAtReleaseMax != null) {
            String ageAtReleaseExpr = "CAST((julianday(COALESCE(s.release_date, alb.release_date)) - julianday(ar.birth_date)) / 365.25 AS INTEGER)";
            if (ageAtReleaseMin != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND COALESCE(s.release_date, alb.release_date) IS NOT NULL AND ").append(ageAtReleaseExpr).append(" >= ? ");
                params.add(ageAtReleaseMin);
            }
            if (ageAtReleaseMax != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND COALESCE(s.release_date, alb.release_date) IS NOT NULL AND ").append(ageAtReleaseExpr).append(" <= ? ");
                params.add(ageAtReleaseMax);
            }
        }
        
        // Birth Date filter
        if (birthDateMode != null && !birthDateMode.isEmpty()) {
            switch (birthDateMode) {
                case "isnull":
                    sql.append(" AND ar.birth_date IS NULL");
                    break;
                case "isnotnull":
                    sql.append(" AND ar.birth_date IS NOT NULL");
                    break;
                case "exact":
                    if (birthDate != null && !birthDate.isEmpty()) {
                        sql.append(" AND DATE(ar.birth_date) = ?");
                        params.add(birthDate);
                    }
                    break;
                case "gte":
                    if (birthDate != null && !birthDate.isEmpty()) {
                        sql.append(" AND DATE(ar.birth_date) >= ?");
                        params.add(birthDate);
                    }
                    break;
                case "lte":
                    if (birthDate != null && !birthDate.isEmpty()) {
                        sql.append(" AND DATE(ar.birth_date) <= ?");
                        params.add(birthDate);
                    }
                    break;
                case "between":
                    if (birthDateFrom != null && !birthDateFrom.isEmpty()) {
                        sql.append(" AND DATE(ar.birth_date) >= ?");
                        params.add(birthDateFrom);
                    }
                    if (birthDateTo != null && !birthDateTo.isEmpty()) {
                        sql.append(" AND DATE(ar.birth_date) <= ?");
                        params.add(birthDateTo);
                    }
                    break;
            }
        }
        
        // Death Date filter
        if (deathDateMode != null && !deathDateMode.isEmpty()) {
            switch (deathDateMode) {
                case "isnull":
                    sql.append(" AND ar.death_date IS NULL");
                    break;
                case "isnotnull":
                    sql.append(" AND ar.death_date IS NOT NULL");
                    break;
                case "exact":
                    if (deathDate != null && !deathDate.isEmpty()) {
                        sql.append(" AND DATE(ar.death_date) = ?");
                        params.add(deathDate);
                    }
                    break;
                case "gte":
                    if (deathDate != null && !deathDate.isEmpty()) {
                        sql.append(" AND DATE(ar.death_date) >= ?");
                        params.add(deathDate);
                    }
                    break;
                case "lte":
                    if (deathDate != null && !deathDate.isEmpty()) {
                        sql.append(" AND DATE(ar.death_date) <= ?");
                        params.add(deathDate);
                    }
                    break;
                case "between":
                    if (deathDateFrom != null && !deathDateFrom.isEmpty()) {
                        sql.append(" AND DATE(ar.death_date) >= ?");
                        params.add(deathDateFrom);
                    }
                    if (deathDateTo != null && !deathDateTo.isEmpty()) {
                        sql.append(" AND DATE(ar.death_date) <= ?");
                        params.add(deathDateTo);
                    }
                    break;
            }
        }
        
        // Length filter (song length_seconds)
        if (lengthMode != null && !lengthMode.isEmpty()) {
            if ("null".equalsIgnoreCase(lengthMode) || "zero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND (s.length_seconds IS NULL OR s.length_seconds = 0) ");
            } else if ("notnull".equalsIgnoreCase(lengthMode) || "nonzero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND (s.length_seconds IS NOT NULL AND s.length_seconds > 0) ");
            } else if ("lt".equalsIgnoreCase(lengthMode) && lengthMax != null) {
                sql.append(" AND s.length_seconds < ? ");
                params.add(lengthMax);
            } else if ("gt".equalsIgnoreCase(lengthMode) && lengthMin != null) {
                sql.append(" AND s.length_seconds > ? ");
                params.add(lengthMin);
            } else {
                // Default "range" mode
                if (lengthMin != null) {
                    sql.append(" AND s.length_seconds >= ? ");
                    params.add(lengthMin);
                }
                if (lengthMax != null) {
                    sql.append(" AND s.length_seconds <= ? ");
                    params.add(lengthMax);
                }
            }
        }
        
        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "s.id", "song", "weekly", "weeks",
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartDateFrom, weeklyChartDateTo, weeklyChartSeason,
                weeklyChartPeakWeeks, weeklyChartPeakWeeksMode);

        appendSongTrlFilter(sql, params, trlPeak, trlPeakMode, trlDays, trlDaysAtPeak, trlDaysAtPeakMode, trlDateFrom, trlDateTo);
        appendSongVatosCuntdownFilter(sql, params, vatosCuntdownPeak, vatosCuntdownPeakMode, vatosCuntdownDays, vatosCuntdownDaysAtPeak, vatosCuntdownDaysAtPeakMode, vatosCuntdownDateFrom, vatosCuntdownDateTo);
        appendSongBillboardFilter(sql, params, billboardPeak, billboardPeakMode, billboardWeeks, billboardWeeksAtPeak, billboardWeeksAtPeakMode, billboardDateFrom, billboardDateTo);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "s.id", "song", "seasonal", "seasons",
                seasonalChartPeak, seasonalChartSeasons, seasonalChartDateFrom, seasonalChartDateTo, seasonalChartSeason);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "s.id", "song", "yearly", "years",
                yearlyChartPeak, yearlyChartYears, yearlyChartDateFrom, yearlyChartDateTo, null);
        
        appendSongSortOrder(sql, sortBy, sortDirection, sortBy2, sortDirection2, sortBy3, sortDirection3, query.randomSeed());
        
        sql.append(" LIMIT ? OFFSET ?");
        params.add(limit);
        params.add(offset);
        
        return jdbcTemplate.query(sql.toString(), (rs, rowNum) -> SongStatsRow.from(rs), params.toArray());
    }

    private void appendFeaturedArtistFilter(StringBuilder sql, List<Object> params, List<Integer> featuredArtistIds) {
        if (featuredArtistIds == null || featuredArtistIds.isEmpty()) {
            return;
        }
        String placeholders = String.join(",", featuredArtistIds.stream().map(id -> "?").toList());
        sql.append(" AND EXISTS (SELECT 1 FROM SongFeaturedArtist sfa ")
                .append("WHERE sfa.song_id = s.id AND sfa.artist_id IN (")
                .append(placeholders).append(") )");
        params.addAll(featuredArtistIds);
    }

    private void appendSongSortOrder(StringBuilder sql, String sortBy, String sortDirection,
                                     String sortBy2, String sortDirection2,
                                     String sortBy3, String sortDirection3,
                                     Integer randomSeed) {
        List<String> clauses = new ArrayList<>();
        List<String> appliedSorts = new ArrayList<>();

        String effectiveSortBy = sortBy != null ? sortBy : "name";
        boolean hasSecondSort = sortBy2 != null && !sortBy2.isBlank();
        boolean hasThirdSort = sortBy3 != null && !sortBy3.isBlank();

        appendSongSortClause(clauses, appliedSorts, effectiveSortBy, sortDirection, !hasSecondSort, randomSeed);
        appendSongSortClause(clauses, appliedSorts, sortBy2, sortDirection2, !hasThirdSort, randomSeed);
        appendSongSortClause(clauses, appliedSorts, sortBy3, sortDirection3, true, randomSeed);

        clauses.add("play_count DESC");
        clauses.add("s.name");
        sql.append(" ORDER BY ").append(String.join(", ", clauses));
    }

    private void appendSongSortClause(List<String> clauses, List<String> appliedSorts, String sortBy, String sortDirection, boolean allowInternalTieBreakers, Integer randomSeed) {
        if (sortBy == null || sortBy.isBlank() || appliedSorts.contains(sortBy)) {
            return;
        }

        String dir = "desc".equalsIgnoreCase(sortDirection) ? "DESC" : "ASC";
        String nullsOrder = "desc".equalsIgnoreCase(sortDirection) ? "NULLS LAST" : "NULLS FIRST";
        String clause = switch (sortBy) {
            case "artist" -> "ar.name " + dir;
            case "album" -> "alb.name " + dir + " " + nullsOrder;
            case "country" -> "ar.country " + dir + " " + nullsOrder;
            case "ethnicity" -> "e.name " + dir + " " + nullsOrder;
            case "featured_artist_count" -> "featured_artist_count " + dir;
            case "release_date" -> "COALESCE(s.release_date, alb.release_date) " + dir + " " + nullsOrder;
            case "genre" -> "genre_name " + dir + " " + nullsOrder;
            case "language" -> "language_name " + dir + " " + nullsOrder;
            case "legacy_plays" -> "robertlover_play_count " + dir;
            case "length" -> "s.length_seconds " + dir + " " + nullsOrder;
            case "plays" -> "play_count " + dir;
            case "primary_plays" -> "vatito_play_count " + dir;
            case "track_number" -> "s.track_number " + dir + " " + nullsOrder;
            case "subgenre" -> "subgenre_name " + dir + " " + nullsOrder;
            case "time" -> "(s.length_seconds * play_count) " + dir;
            case "first_listened" -> "first_listened " + dir + " " + nullsOrder;
            case "last_listened" -> "last_listened " + dir + " " + nullsOrder;
            case "days_listened" -> "days_listened " + dir;
            case "weeks_listened" -> "weeks_listened " + dir;
            case "months_listened" -> "months_listened " + dir;
            case "years_listened" -> "years_listened " + dir;
            // Consistency: years with plays, ties to the higher share (later first year), then plays
            case "consistency" -> "years_listened " + dir + ", substr(first_listened, 1, 4) " + dir + " " + nullsOrder
                    + ", play_count " + dir;
            case "age_at_release" -> "CAST((julianday(COALESCE(s.release_date, alb.release_date)) - julianday(ar.birth_date)) / 365.25 AS INTEGER) " + dir + " " + nullsOrder;
            case "birth_date" -> "ar.birth_date " + dir + " " + nullsOrder;
            case "billboard_peak" -> allowInternalTieBreakers
                    ? "billboard_peak " + dir + " NULLS LAST, billboard_weeks DESC NULLS LAST"
                    : "billboard_peak " + dir + " NULLS LAST";
            case "billboard_weeks" -> "billboard_weeks " + dir;
            case "billboard_weeks_at_peak" -> "billboard_weeks_at_peak " + dir + " NULLS LAST";
            case "death_date" -> "ar.death_date " + dir + " " + nullsOrder;
            case "image_count" -> "image_count " + dir;
            case "random" -> RandomSortUtils.sqliteNumericExpression("s.id", randomSeed);
                case "seasonal_chart_peak" -> allowInternalTieBreakers
                    ? "seasonal_chart_peak " + dir + " NULLS LAST, seasonal_chart_peak_start_date DESC NULLS LAST"
                    : "seasonal_chart_peak " + dir + " NULLS LAST";
            case "trl_days" -> "trl_days " + dir;
            case "trl_days_at_peak" -> "trl_days_at_peak " + dir + " NULLS LAST";
            case "trl_peak" -> allowInternalTieBreakers
                    ? "trl_peak " + dir + " NULLS LAST, trl_days DESC NULLS LAST"
                    : "trl_peak " + dir + " NULLS LAST";
                case "weekly_chart_peak" -> allowInternalTieBreakers
                    ? "weekly_chart_peak " + dir + " NULLS LAST, weekly_chart_peak_start_date DESC NULLS LAST"
                    : "weekly_chart_peak " + dir + " NULLS LAST";
            case "weekly_chart_weeks" -> "weekly_chart_weeks " + dir;
            case "weekly_chart_peak_weeks" -> "weekly_chart_peak_weeks " + dir + " NULLS LAST";
            case "vatos_cuntdown_days" -> "vatos_cuntdown_days " + dir;
            case "vatos_cuntdown_days_at_peak" -> "vatos_cuntdown_days_at_peak " + dir + " NULLS LAST";
                case "vatos_cuntdown_peak" -> allowInternalTieBreakers
                    ? "vatos_cuntdown_peak " + dir + " NULLS LAST, vatos_cuntdown_days DESC NULLS LAST"
                    : "vatos_cuntdown_peak " + dir + " NULLS LAST";
                case "yearly_chart_peak" -> allowInternalTieBreakers
                    ? "yearly_chart_peak " + dir + " NULLS LAST, yearly_chart_peak_period DESC NULLS LAST"
                    : "yearly_chart_peak " + dir + " NULLS LAST";
            default -> "s.name " + dir;
        };

        clauses.add(clause);
        appliedSorts.add(sortBy);
    }
    
    public long countSongsWithFilters(String name, List<Integer> artistName, List<Integer> featuredArtistIds, String albumName,
                                      List<Integer> genreIds, String genreMode,
                                      List<Integer> subgenreIds, String subgenreMode,
                                      List<Integer> languageIds, String languageMode,
                                      List<Integer> genderIds, String genderMode,
                                      List<Integer> ethnicityIds, String ethnicityMode,
                                      List<String> countries, String countryMode,
                                      List<Integer> tagIds, String tagMode,
                                      List<String> accounts, String accountMode,
                                      String releaseDate, String releaseDateFrom, String releaseDateTo, String releaseDateMode,
                                      String firstListenedDate, String firstListenedDateFrom, String firstListenedDateTo, String firstListenedDateMode,
                                      String lastListenedDate, String lastListenedDateFrom, String lastListenedDateTo, String lastListenedDateMode,
                                      String listenedDateFrom, String listenedDateTo,
                                      String organized, Integer imageCountMin, Integer imageCountMax, String hasFeaturedArtists, String isBand, String isSingle,
                                      String itunesIdsJson, String inItunes,
                                      Integer ageMin, Integer ageMax, String ageMode,
                                      Integer ageAtReleaseMin, Integer ageAtReleaseMax,
                                      String birthDate, String birthDateFrom, String birthDateTo, String birthDateMode,
                                      String deathDate, String deathDateFrom, String deathDateTo, String deathDateMode,
                                      Integer playCountMin, Integer playCountMax,
                                      Integer trackNumber, String trackNumberMode,
                                      Integer lengthMin, Integer lengthMax, String lengthMode,
                                      Integer weeklyChartPeak, String weeklyChartPeakMode, Integer weeklyChartWeeks,
                                      Integer weeklyChartPeakWeeks, String weeklyChartPeakWeeksMode,
                                      String weeklyChartDateFrom, String weeklyChartDateTo, String weeklyChartSeason,
                                      Integer trlPeak, String trlPeakMode, Integer trlDays,
                                      Integer trlDaysAtPeak, String trlDaysAtPeakMode,
                                      String trlDateFrom, String trlDateTo,
                                      Integer vatosCuntdownPeak, String vatosCuntdownPeakMode, Integer vatosCuntdownDays,
                                      Integer vatosCuntdownDaysAtPeak, String vatosCuntdownDaysAtPeakMode,
                                      String vatosCuntdownDateFrom, String vatosCuntdownDateTo,
                                      Integer billboardPeak, String billboardPeakMode, Integer billboardWeeks,
                                      Integer billboardWeeksAtPeak, String billboardWeeksAtPeakMode,
                                      String billboardDateFrom, String billboardDateTo,
                                      Integer seasonalChartPeak, Integer seasonalChartSeasons,
                                      String seasonalChartDateFrom, String seasonalChartDateTo, String seasonalChartSeason,
                                      Integer yearlyChartPeak, Integer yearlyChartYears,
                                      String yearlyChartDateFrom, String yearlyChartDateTo) {
        // Build account filter subquery for play_stats if we need play count filter
        StringBuilder accountFilterClause = new StringBuilder();
        List<Object> accountParams = new ArrayList<>();
        if (accounts != null && !accounts.isEmpty() && "includes".equalsIgnoreCase(accountMode)) {
            accountFilterClause.append(" AND p.account IN (");
            for (int i = 0; i < accounts.size(); i++) {
                if (i > 0) accountFilterClause.append(",");
                accountFilterClause.append("?");
                accountParams.add(accounts.get(i));
            }
            accountFilterClause.append(")");
        } else if (accounts != null && !accounts.isEmpty() && "excludes".equalsIgnoreCase(accountMode)) {
            accountFilterClause.append(" AND p.account NOT IN (");
            for (int i = 0; i < accounts.size(); i++) {
                if (i > 0) accountFilterClause.append(",");
                accountFilterClause.append("?");
                accountParams.add(accounts.get(i));
            }
            accountFilterClause.append(")");
        }
        
        // Build listened date filter for the play_stats subquery
        StringBuilder listenedDateFilterClause = new StringBuilder();
        List<Object> listenedDateParams = new ArrayList<>();
        if (listenedDateFrom != null && !listenedDateFrom.isEmpty()) {
            listenedDateFilterClause.append(" AND DATE(p.play_date) >= DATE(?)");
            listenedDateParams.add(listenedDateFrom);
        }
        if (listenedDateTo != null && !listenedDateTo.isEmpty()) {
            listenedDateFilterClause.append(" AND DATE(p.play_date) <= DATE(?)");
            listenedDateParams.add(listenedDateTo);
        }
        
        boolean hasListenedDateFilter = (listenedDateFrom != null && !listenedDateFrom.isEmpty()) || 
                                        (listenedDateTo != null && !listenedDateTo.isEmpty());
        
        StringBuilder sql = new StringBuilder();
        sql.append("""
            SELECT COUNT(*)
            FROM Song s
            LEFT JOIN Artist ar ON s.artist_id = ar.id
            LEFT JOIN Album alb ON s.album_id = alb.id
            """);
        
        // Add play_stats JOIN if we need to filter by play count or listened date
        if (playCountMin != null || playCountMax != null || hasListenedDateFilter) {
            String joinType = hasListenedDateFilter ? "INNER JOIN" : "LEFT JOIN";
            sql.append(joinType).append("""
                 (
                    SELECT p.song_id, COUNT(*) as play_count
                    FROM Play p
                    WHERE 1=1 """);
            sql.append(accountFilterClause);
            sql.append(listenedDateFilterClause);
            sql.append("""
                    GROUP BY p.song_id
                ) play_stats ON play_stats.song_id = s.id
                """);
        }
        
        sql.append(" WHERE 1=1 ");
        
        List<Object> params = new ArrayList<>();
        // Add account params for play_stats subquery
        if (playCountMin != null || playCountMax != null || hasListenedDateFilter) {
            params.addAll(accountParams);
            params.addAll(listenedDateParams);
        }
        
        // Name filters with accent-insensitive search
        if (name != null && !name.trim().isEmpty()) {
            sql.append(" AND ").append(library.util.StringNormalizer.sqlNormalizeColumn("s.name")).append(" LIKE ?");
            params.add("%" + library.util.StringNormalizer.normalizeForSearch(name) + "%");
        }
        
        ArtistFilterMode.appendSqlFilter(sql, params, "ar.id", artistName);

        appendFeaturedArtistFilter(sql, params, featuredArtistIds);
        
        // Album name filter
        if (albumName != null && !albumName.trim().isEmpty()) {
            sql.append(" AND ").append(library.util.StringNormalizer.sqlNormalizeColumn("alb.name")).append(" LIKE ?");
            params.add("%" + library.util.StringNormalizer.normalizeForSearch(albumName) + "%");
        }
        
        if (genreMode != null) {
            String placeholders = genreIds != null ? String.join(",", genreIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(genreMode)) {
                sql.append(" AND (s.override_genre_id IS NULL AND (alb.override_genre_id IS NULL AND ar.genre_id IS NULL))");
            } else if ("isnotnull".equals(genreMode)) {
                sql.append(" AND (s.override_genre_id IS NOT NULL OR alb.override_genre_id IS NOT NULL OR ar.genre_id IS NOT NULL)");
            } else if (genreIds != null && !genreIds.isEmpty()) {
                if ("includes".equals(genreMode)) {
                    sql.append(" AND ((s.override_genre_id IN (").append(placeholders).append(") ) OR (s.override_genre_id IS NULL AND ((alb.override_genre_id IN (").append(placeholders).append(") ) OR (alb.override_genre_id IS NULL AND ar.genre_id IN (").append(placeholders).append(") ))))");
                    params.addAll(genreIds);
                    params.addAll(genreIds);
                    params.addAll(genreIds);
                } else if ("excludes".equals(genreMode)) {
                    sql.append(" AND (COALESCE(s.override_genre_id, alb.override_genre_id, ar.genre_id) NOT IN (").append(placeholders).append(") OR COALESCE(s.override_genre_id, alb.override_genre_id, ar.genre_id) IS NULL)");
                    params.addAll(genreIds);
                }
            }
        }
        
        if (subgenreMode != null) {
            String placeholders = subgenreIds != null ? String.join(",", subgenreIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(subgenreMode)) {
                sql.append(" AND (s.override_subgenre_id IS NULL AND (alb.override_subgenre_id IS NULL AND ar.subgenre_id IS NULL))");
            } else if ("isnotnull".equals(subgenreMode)) {
                sql.append(" AND (s.override_subgenre_id IS NOT NULL OR alb.override_subgenre_id IS NOT NULL OR ar.subgenre_id IS NOT NULL)");
            } else if (subgenreIds != null && !subgenreIds.isEmpty()) {
                if ("includes".equals(subgenreMode)) {
                    sql.append(" AND ((s.override_subgenre_id IN (").append(placeholders).append(") ) OR (s.override_subgenre_id IS NULL AND ((alb.override_subgenre_id IN (").append(placeholders).append(") ) OR (alb.override_subgenre_id IS NULL AND ar.subgenre_id IN (").append(placeholders).append(") ))))");
                    params.addAll(subgenreIds);
                    params.addAll(subgenreIds);
                    params.addAll(subgenreIds);
                } else if ("excludes".equals(subgenreMode)) {
                    sql.append(" AND (COALESCE(s.override_subgenre_id, alb.override_subgenre_id, ar.subgenre_id) NOT IN (").append(placeholders).append(") OR COALESCE(s.override_subgenre_id, alb.override_subgenre_id, ar.subgenre_id) IS NULL)");
                    params.addAll(subgenreIds);
                }
            }
        }
        
        if (languageMode != null) {
            String placeholders = languageIds != null ? String.join(",", languageIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(languageMode)) {
                sql.append(" AND (s.override_language_id IS NULL AND (alb.override_language_id IS NULL AND ar.language_id IS NULL))");
            } else if ("isnotnull".equals(languageMode)) {
                sql.append(" AND (s.override_language_id IS NOT NULL OR alb.override_language_id IS NOT NULL OR ar.language_id IS NOT NULL)");
            } else if (languageIds != null && !languageIds.isEmpty()) {
                if ("includes".equals(languageMode)) {
                    sql.append(" AND ((s.override_language_id IN (").append(placeholders).append(") ) OR (s.override_language_id IS NULL AND ((alb.override_language_id IN (").append(placeholders).append(") ) OR (alb.override_language_id IS NULL AND ar.language_id IN (").append(placeholders).append(") ))))");
                    params.addAll(languageIds);
                    params.addAll(languageIds);
                    params.addAll(languageIds);
                } else if ("excludes".equals(languageMode)) {
                    sql.append(" AND (COALESCE(s.override_language_id, alb.override_language_id, ar.language_id) NOT IN (").append(placeholders).append(") OR COALESCE(s.override_language_id, alb.override_language_id, ar.language_id) IS NULL)");
                    params.addAll(languageIds);
                }
            }
        }
        
        if (genderMode != null) {
            String placeholders = genderIds != null ? String.join(",", genderIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(genderMode)) {
                sql.append(" AND (s.override_gender_id IS NULL AND ar.gender_id IS NULL)");
            } else if ("isnotnull".equals(genderMode)) {
                sql.append(" AND (s.override_gender_id IS NOT NULL OR ar.gender_id IS NOT NULL)");
            } else if (genderIds != null && !genderIds.isEmpty()) {
                if ("includes".equals(genderMode)) {
                    sql.append(" AND ((s.override_gender_id IN (").append(placeholders).append(") ) OR (s.override_gender_id IS NULL AND ar.gender_id IN (").append(placeholders).append(") ))");
                    params.addAll(genderIds);
                    params.addAll(genderIds);
                } else if ("excludes".equals(genderMode)) {
                    sql.append(" AND (COALESCE(s.override_gender_id, ar.gender_id) NOT IN (").append(placeholders).append(") OR COALESCE(s.override_gender_id, ar.gender_id) IS NULL)");
                    params.addAll(genderIds);
                }
            }
        }
        
        if (ethnicityMode != null) {
            String placeholders = ethnicityIds != null ? String.join(",", ethnicityIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(ethnicityMode)) {
                sql.append(" AND (s.override_ethnicity_id IS NULL AND ar.ethnicity_id IS NULL)");
            } else if ("isnotnull".equals(ethnicityMode)) {
                sql.append(" AND (s.override_ethnicity_id IS NOT NULL OR ar.ethnicity_id IS NOT NULL)");
            } else if (ethnicityIds != null && !ethnicityIds.isEmpty()) {
                if ("includes".equals(ethnicityMode)) {
                    sql.append(" AND ((s.override_ethnicity_id IN (").append(placeholders).append(") ) OR (s.override_ethnicity_id IS NULL AND ar.ethnicity_id IN (").append(placeholders).append(") ))");
                    params.addAll(ethnicityIds);
                    params.addAll(ethnicityIds);
                } else if ("excludes".equals(ethnicityMode)) {
                    sql.append(" AND (COALESCE(s.override_ethnicity_id, ar.ethnicity_id) NOT IN (").append(placeholders).append(") OR COALESCE(s.override_ethnicity_id, ar.ethnicity_id) IS NULL)");
                    params.addAll(ethnicityIds);
                }
            }
        }
        
        if (countryMode != null) {
            if ("isnull".equals(countryMode)) {
                sql.append(" AND ar.country IS NULL");
            } else if ("isnotnull".equals(countryMode)) {
                sql.append(" AND ar.country IS NOT NULL");
            } else if (countries != null && !countries.isEmpty()) {
                String placeholders = String.join(",", countries.stream().map(c -> "?").toList());
                if ("includes".equals(countryMode)) {
                    sql.append(" AND ar.country IN (").append(placeholders).append(")");
                    params.addAll(countries);
                } else if ("excludes".equals(countryMode)) {
                    sql.append(" AND (ar.country NOT IN (").append(placeholders).append(") OR ar.country IS NULL)");
                    params.addAll(countries);
                }
            }
        }
        
        // Account includes filters rows. Account excludes only scopes play_stats, matching list rows.
        if (accounts != null && !accounts.isEmpty()) {
            if ("includes".equalsIgnoreCase(accountMode)) {
                sql.append(" AND EXISTS (SELECT 1 FROM Play p WHERE p.song_id = s.id AND p.account IN (");
                for (int i = 0; i < accounts.size(); i++) {
                    if (i > 0) sql.append(",");
                    sql.append("?");
                    params.add(accounts.get(i));
                }
                sql.append("))");
            }
        }
        
        // Release date filter
        if (releaseDateMode != null) {
            switch (releaseDateMode) {
                case "exact" -> {
                    if (releaseDate != null && !releaseDate.trim().isEmpty()) {
                        sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) = DATE(?)");
                        params.add(releaseDate);
                    }
                }
                case "gt" -> {
                    if (releaseDate != null && !releaseDate.trim().isEmpty()) {
                        sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) > DATE(?)");
                        params.add(releaseDate);
                    }
                }
                case "lt" -> {
                    if (releaseDate != null && !releaseDate.trim().isEmpty()) {
                        sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) < DATE(?)");
                        params.add(releaseDate);
                    }
                }
                case "gte" -> {
                    if (releaseDate != null && !releaseDate.trim().isEmpty()) {
                        sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) >= DATE(?)");
                        params.add(releaseDate);
                    }
                }
                case "lte" -> {
                    if (releaseDate != null && !releaseDate.trim().isEmpty()) {
                        sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) <= DATE(?)");
                        params.add(releaseDate);
                    }
                }
                case "between" -> {
                    if (releaseDateFrom != null && !releaseDateFrom.trim().isEmpty() && 
                        releaseDateTo != null && !releaseDateTo.trim().isEmpty()) {
                        sql.append(" AND DATE(COALESCE(s.release_date, alb.release_date)) >= DATE(?) AND DATE(COALESCE(s.release_date, alb.release_date)) <= DATE(?)");
                        params.add(releaseDateFrom);
                        params.add(releaseDateTo);
                    }
                }
                case "isnull" -> sql.append(" AND COALESCE(s.release_date, alb.release_date) IS NULL");
                case "isnotnull" -> sql.append(" AND COALESCE(s.release_date, alb.release_date) IS NOT NULL");
            }
        }

        // Tag filter
        SqlFilterHelper.appendTagFilter(sql, params, "s.id", "SongTag", "song_id", tagIds, tagMode);
        
        // First listened date filter
        if (firstListenedDate != null && !firstListenedDate.trim().isEmpty() && firstListenedDateMode != null) {
            switch (firstListenedDateMode) {
                case "exact" -> {
                    sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id = s.id)) = DATE(?)");
                    params.add(firstListenedDate);
                }
                case "gte" -> {
                    sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id = s.id)) >= DATE(?)");
                    params.add(firstListenedDate);
                }
                case "lte" -> {
                    sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id = s.id)) <= DATE(?)");
                    params.add(firstListenedDate);
                }
            }
        }
        
        // First listened between filter
        if ("between".equals(firstListenedDateMode) && firstListenedDateFrom != null && !firstListenedDateFrom.trim().isEmpty()
                && firstListenedDateTo != null && !firstListenedDateTo.trim().isEmpty()) {
            sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id = s.id)) >= DATE(?) AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id = s.id)) <= DATE(?)");
            params.add(firstListenedDateFrom);
            params.add(firstListenedDateTo);
        }
        
        // Last listened date filter
        if (lastListenedDate != null && !lastListenedDate.trim().isEmpty() && lastListenedDateMode != null) {
            switch (lastListenedDateMode) {
                case "exact" -> {
                    sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id = s.id)) = DATE(?)");
                    params.add(lastListenedDate);
                }
                case "gte" -> {
                    sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id = s.id)) >= DATE(?)");
                    params.add(lastListenedDate);
                }
                case "lte" -> {
                    sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id = s.id)) <= DATE(?)");
                    params.add(lastListenedDate);
                }
            }
        }
        
        // Last listened between filter
        if ("between".equals(lastListenedDateMode) && lastListenedDateFrom != null && !lastListenedDateFrom.trim().isEmpty()
                && lastListenedDateTo != null && !lastListenedDateTo.trim().isEmpty()) {
            sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id = s.id)) >= DATE(?) AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id = s.id)) <= DATE(?)");
            params.add(lastListenedDateFrom);
            params.add(lastListenedDateTo);
        }
        
        // Organized filter
        if (organized != null && !organized.isEmpty()) {
            if ("true".equalsIgnoreCase(organized)) {
                sql.append(" AND s.organized = 1 ");
            } else if ("false".equalsIgnoreCase(organized)) {
                sql.append(" AND (s.organized = 0 OR s.organized IS NULL) ");
            }
        }
        
        // Image Count filter (counts primary image + gallery images)
        if (imageCountMin != null) {
            sql.append(" AND ((CASE WHEN s.single_cover IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM SongImage WHERE song_id = s.id)) >= ? ");
            params.add(imageCountMin);
        }
        if (imageCountMax != null) {
            sql.append(" AND ((CASE WHEN s.single_cover IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM SongImage WHERE song_id = s.id)) <= ? ");
            params.add(imageCountMax);
        }
        
        // Has Featured Artists filter
        if (hasFeaturedArtists != null && !hasFeaturedArtists.isEmpty()) {
            if ("true".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND EXISTS (SELECT 1 FROM SongFeaturedArtist sfa WHERE sfa.song_id = s.id) ");
            } else if ("false".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND NOT EXISTS (SELECT 1 FROM SongFeaturedArtist sfa WHERE sfa.song_id = s.id) ");
            }
        }
        
        // Is Band filter (from artist)
        if (isBand != null && !isBand.isEmpty()) {
            if ("true".equalsIgnoreCase(isBand)) {
                sql.append(" AND ar.is_band = 1 ");
            } else if ("false".equalsIgnoreCase(isBand)) {
                sql.append(" AND ar.is_band = 0 ");
            }
        }
        
        // iTunes filter (pre-computed ID set via json_each)
        SqlFilterHelper.appendItunesIdFilter(sql, params, "s.id", itunesIdsJson, inItunes);
        
        // Is Single filter
        if (isSingle != null && !isSingle.isEmpty()) {
            if ("true".equalsIgnoreCase(isSingle)) {
                sql.append(" AND s.is_single = 1 ");
            } else if ("false".equalsIgnoreCase(isSingle)) {
                sql.append(" AND s.is_single = 0 ");
            }
        }
        
        // Age filter (artist's current age, or age at death if deceased)
        if (ageMin != null || ageMax != null) {
            String ageExpr = "CAST((julianday(COALESCE(ar.death_date, DATE('now'))) - julianday(ar.birth_date)) / 365.25 AS INTEGER)";
            if (ageMin != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND ").append(ageExpr).append(" >= ? ");
                params.add(ageMin);
            }
            if (ageMax != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND ").append(ageExpr).append(" <= ? ");
                params.add(ageMax);
            }
        }
        
        // Age at Release filter (artist's age when song was released)
        if (ageAtReleaseMin != null || ageAtReleaseMax != null) {
            String ageAtReleaseExpr = "CAST((julianday(COALESCE(s.release_date, alb.release_date)) - julianday(ar.birth_date)) / 365.25 AS INTEGER)";
            if (ageAtReleaseMin != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND COALESCE(s.release_date, alb.release_date) IS NOT NULL AND ").append(ageAtReleaseExpr).append(" >= ? ");
                params.add(ageAtReleaseMin);
            }
            if (ageAtReleaseMax != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND COALESCE(s.release_date, alb.release_date) IS NOT NULL AND ").append(ageAtReleaseExpr).append(" <= ? ");
                params.add(ageAtReleaseMax);
            }
        }
        
        // Birth Date filter
        if (birthDateMode != null && !birthDateMode.isEmpty()) {
            switch (birthDateMode) {
                case "isnull":
                    sql.append(" AND ar.birth_date IS NULL");
                    break;
                case "isnotnull":
                    sql.append(" AND ar.birth_date IS NOT NULL");
                    break;
                case "exact":
                    if (birthDate != null && !birthDate.isEmpty()) {
                        sql.append(" AND DATE(ar.birth_date) = ?");
                        params.add(birthDate);
                    }
                    break;
                case "gte":
                    if (birthDate != null && !birthDate.isEmpty()) {
                        sql.append(" AND DATE(ar.birth_date) >= ?");
                        params.add(birthDate);
                    }
                    break;
                case "lte":
                    if (birthDate != null && !birthDate.isEmpty()) {
                        sql.append(" AND DATE(ar.birth_date) <= ?");
                        params.add(birthDate);
                    }
                    break;
                case "between":
                    if (birthDateFrom != null && !birthDateFrom.isEmpty()) {
                        sql.append(" AND DATE(ar.birth_date) >= ?");
                        params.add(birthDateFrom);
                    }
                    if (birthDateTo != null && !birthDateTo.isEmpty()) {
                        sql.append(" AND DATE(ar.birth_date) <= ?");
                        params.add(birthDateTo);
                    }
                    break;
            }
        }
        
        // Death Date filter
        if (deathDateMode != null && !deathDateMode.isEmpty()) {
            switch (deathDateMode) {
                case "isnull":
                    sql.append(" AND ar.death_date IS NULL");
                    break;
                case "isnotnull":
                    sql.append(" AND ar.death_date IS NOT NULL");
                    break;
                case "exact":
                    if (deathDate != null && !deathDate.isEmpty()) {
                        sql.append(" AND DATE(ar.death_date) = ?");
                        params.add(deathDate);
                    }
                    break;
                case "gte":
                    if (deathDate != null && !deathDate.isEmpty()) {
                        sql.append(" AND DATE(ar.death_date) >= ?");
                        params.add(deathDate);
                    }
                    break;
                case "lte":
                    if (deathDate != null && !deathDate.isEmpty()) {
                        sql.append(" AND DATE(ar.death_date) <= ?");
                        params.add(deathDate);
                    }
                    break;
                case "between":
                    if (deathDateFrom != null && !deathDateFrom.isEmpty()) {
                        sql.append(" AND DATE(ar.death_date) >= ?");
                        params.add(deathDateFrom);
                    }
                    if (deathDateTo != null && !deathDateTo.isEmpty()) {
                        sql.append(" AND DATE(ar.death_date) <= ?");
                        params.add(deathDateTo);
                    }
                    break;
            }
        }
        
        // Play count filter
        if (playCountMin != null) {
            sql.append(" AND COALESCE(play_stats.play_count, 0) >= ? ");
            params.add(playCountMin);
        }
        if (playCountMax != null) {
            sql.append(" AND COALESCE(play_stats.play_count, 0) <= ? ");
            params.add(playCountMax);
        }

        // Track number filter
        if (trackNumberMode != null && !trackNumberMode.isEmpty()) {
            if ("isnull".equalsIgnoreCase(trackNumberMode)) {
                sql.append(" AND s.track_number IS NULL ");
            } else if ("isnotnull".equalsIgnoreCase(trackNumberMode)) {
                sql.append(" AND s.track_number IS NOT NULL ");
            } else if (trackNumber != null) {
                sql.append(" AND s.track_number = ? ");
                params.add(trackNumber);
            }
        } else if (trackNumber != null) {
            sql.append(" AND s.track_number = ? ");
            params.add(trackNumber);
        }
        
        // Length filter (song length_seconds)
        if (lengthMode != null && !lengthMode.isEmpty()) {
            if ("null".equalsIgnoreCase(lengthMode) || "zero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND (s.length_seconds IS NULL OR s.length_seconds = 0) ");
            } else if ("notnull".equalsIgnoreCase(lengthMode) || "nonzero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND (s.length_seconds IS NOT NULL AND s.length_seconds > 0) ");
            } else if ("lt".equalsIgnoreCase(lengthMode) && lengthMax != null) {
                sql.append(" AND s.length_seconds < ? ");
                params.add(lengthMax);
            } else if ("gt".equalsIgnoreCase(lengthMode) && lengthMin != null) {
                sql.append(" AND s.length_seconds > ? ");
                params.add(lengthMin);
            } else {
                // Default "range" mode
                if (lengthMin != null) {
                    sql.append(" AND s.length_seconds >= ? ");
                    params.add(lengthMin);
                }
                if (lengthMax != null) {
                    sql.append(" AND s.length_seconds <= ? ");
                    params.add(lengthMax);
                }
            }
        }
        
        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "s.id", "song", "weekly", "weeks",
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartDateFrom, weeklyChartDateTo, weeklyChartSeason,
                weeklyChartPeakWeeks, weeklyChartPeakWeeksMode);

        appendSongTrlFilter(sql, params, trlPeak, trlPeakMode, trlDays, trlDaysAtPeak, trlDaysAtPeakMode, trlDateFrom, trlDateTo);
        appendSongVatosCuntdownFilter(sql, params, vatosCuntdownPeak, vatosCuntdownPeakMode, vatosCuntdownDays, vatosCuntdownDaysAtPeak, vatosCuntdownDaysAtPeakMode, vatosCuntdownDateFrom, vatosCuntdownDateTo);
        appendSongBillboardFilter(sql, params, billboardPeak, billboardPeakMode, billboardWeeks, billboardWeeksAtPeak, billboardWeeksAtPeakMode, billboardDateFrom, billboardDateTo);
        
        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "s.id", "song", "seasonal", "seasons",
                seasonalChartPeak, seasonalChartSeasons, seasonalChartDateFrom, seasonalChartDateTo, seasonalChartSeason);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "s.id", "song", "yearly", "years",
                yearlyChartPeak, yearlyChartYears, yearlyChartDateFrom, yearlyChartDateTo, null);
        
        Long count = jdbcTemplate.queryForObject(sql.toString(), Long.class, params.toArray());
        return count != null ? count : 0;
    }
    
    /** Effective song gender, genre, ethnicity, language and country: song override, then album, then artist. */
    private static final String BREAKDOWN_KEYS = "COALESCE(s.override_gender_id, ar.gender_id), "
            + "COALESCE(s.override_genre_id, al.override_genre_id, ar.genre_id), "
            + "COALESCE(s.override_ethnicity_id, ar.ethnicity_id), "
            + "COALESCE(s.override_language_id, al.override_language_id, ar.language_id), ar.country";

    private static final String BREAKDOWN_COLUMNS = "COALESCE(s.override_gender_id, ar.gender_id) AS bd_gender, "
            + "COALESCE(s.override_genre_id, al.override_genre_id, ar.genre_id) AS bd_genre, "
            + "COALESCE(s.override_ethnicity_id, ar.ethnicity_id) AS bd_ethnicity, "
            + "COALESCE(s.override_language_id, al.override_language_id, ar.language_id) AS bd_language, "
            + "ar.country AS bd_country";

    /**
     * Count the filtered songs per effective gender, genre, ethnicity, language and country in one GROUP BY,
     * for the list page's breakdown tiles.
     */
    public CatalogBreakdownCounts countSongBreakdownsWithFilters(String name, List<Integer> artistName, List<Integer> featuredArtistIds, String albumName,
                                              List<Integer> genreIds, String genreMode,
                                              List<Integer> subgenreIds, String subgenreMode,
                                              List<Integer> languageIds, String languageMode,
                                              List<Integer> genderIds, String genderMode,
                                              List<Integer> ethnicityIds, String ethnicityMode,
                                              List<String> countries, String countryMode,
                                              List<Integer> tagIds, String tagMode,
                                              List<String> accounts, String accountMode,
                                              String releaseDate, String releaseDateFrom, String releaseDateTo, String releaseDateMode,
                                              String firstListenedDate, String firstListenedDateFrom, String firstListenedDateTo, String firstListenedDateMode,
                                              String lastListenedDate, String lastListenedDateFrom, String lastListenedDateTo, String lastListenedDateMode,
                                              String listenedDateFrom, String listenedDateTo,
                                              String organized, Integer imageCountMin, Integer imageCountMax, String hasFeaturedArtists, String isBand, String isSingle,
                                              Integer ageMin, Integer ageMax, String ageMode,
                                              Integer ageAtReleaseMin, Integer ageAtReleaseMax,
                                              String birthDate, String birthDateFrom, String birthDateTo, String birthDateMode,
                                              String deathDate, String deathDateFrom, String deathDateTo, String deathDateMode,
                                              String itunesIdsJson, String inItunes,
                                              Integer playCountMin, Integer playCountMax,
                                              Integer trackNumber, String trackNumberMode,
                                              Integer lengthMin, Integer lengthMax, String lengthMode,
                                              Integer weeklyChartPeak, String weeklyChartPeakMode, Integer weeklyChartWeeks,
                                              Integer weeklyChartPeakWeeks, String weeklyChartPeakWeeksMode,
                                              String weeklyChartDateFrom, String weeklyChartDateTo, String weeklyChartSeason,
                                              Integer trlPeak, String trlPeakMode, Integer trlDays,
                                              Integer trlDaysAtPeak, String trlDaysAtPeakMode,
                                              String trlDateFrom, String trlDateTo,
                                              Integer vatosCuntdownPeak, String vatosCuntdownPeakMode, Integer vatosCuntdownDays,
                                              Integer vatosCuntdownDaysAtPeak, String vatosCuntdownDaysAtPeakMode,
                                              String vatosCuntdownDateFrom, String vatosCuntdownDateTo,
                                              Integer billboardPeak, String billboardPeakMode, Integer billboardWeeks,
                                              Integer billboardWeeksAtPeak, String billboardWeeksAtPeakMode,
                                              String billboardDateFrom, String billboardDateTo,
                                              Integer seasonalChartPeak, Integer seasonalChartSeasons,
                                              String seasonalChartDateFrom, String seasonalChartDateTo, String seasonalChartSeason,
                                              Integer yearlyChartPeak, Integer yearlyChartYears,
                                              String yearlyChartDateFrom, String yearlyChartDateTo) {
        // Build account filter subquery for the play_stats join
        StringBuilder accountFilterClause = new StringBuilder();
        List<Object> accountParams = new ArrayList<>();
        if (accounts != null && !accounts.isEmpty() && "includes".equalsIgnoreCase(accountMode)) {
            accountFilterClause.append(" AND p.account IN (");
            for (int i = 0; i < accounts.size(); i++) {
                if (i > 0) accountFilterClause.append(",");
                accountFilterClause.append("?");
                accountParams.add(accounts.get(i));
            }
            accountFilterClause.append(")");
        } else if (accounts != null && !accounts.isEmpty() && "excludes".equalsIgnoreCase(accountMode)) {
            accountFilterClause.append(" AND p.account NOT IN (");
            for (int i = 0; i < accounts.size(); i++) {
                if (i > 0) accountFilterClause.append(",");
                accountFilterClause.append("?");
                accountParams.add(accounts.get(i));
            }
            accountFilterClause.append(")");
        }
        
        // Build listened date filter clause
        StringBuilder listenedDateFilterClause = new StringBuilder();
        List<Object> listenedDateParams = new ArrayList<>();
        if (listenedDateFrom != null && !listenedDateFrom.isEmpty()) {
            listenedDateFilterClause.append(" AND DATE(p.play_date) >= DATE(?)");
            listenedDateParams.add(listenedDateFrom);
        }
        if (listenedDateTo != null && !listenedDateTo.isEmpty()) {
            listenedDateFilterClause.append(" AND DATE(p.play_date) <= DATE(?)");
            listenedDateParams.add(listenedDateTo);
        }
        boolean hasListenedDateFilter = listenedDateFilterClause.length() > 0;
        
        StringBuilder sql = new StringBuilder();
        
        // Build base query with effective gender for grouping
        if (accounts != null && !accounts.isEmpty() && "includes".equalsIgnoreCase(accountMode)) {
            sql.append(
                "SELECT " + BREAKDOWN_COLUMNS + ", COUNT(DISTINCT s.id) as cnt " +
                "FROM Song s " +
                "LEFT JOIN Artist ar ON s.artist_id = ar.id " +
                "LEFT JOIN Album al ON s.album_id = al.id ");
            
            if (playCountMin != null || playCountMax != null || hasListenedDateFilter) {
                sql.append(hasListenedDateFilter ? "INNER JOIN (" : "LEFT JOIN (");
                sql.append("SELECT song_id, COUNT(*) as play_count FROM Play p WHERE 1=1 ");
                sql.append(accountFilterClause);
                sql.append(listenedDateFilterClause);
                sql.append(" GROUP BY song_id) play_stats ON play_stats.song_id = s.id ");
            }
            
            sql.append("INNER JOIN Play p ON p.song_id = s.id " +
                "WHERE p.account IN (");
            for (int i = 0; i < accounts.size(); i++) {
                if (i > 0) sql.append(",");
                sql.append("?");
            }
            sql.append(") ");
        } else {
            sql.append(
                "SELECT " + BREAKDOWN_COLUMNS + ", COUNT(*) as cnt " +
                "FROM Song s " +
                "LEFT JOIN Artist ar ON s.artist_id = ar.id " +
                "LEFT JOIN Album al ON s.album_id = al.id ");
            
            if (playCountMin != null || playCountMax != null || hasListenedDateFilter) {
                sql.append(hasListenedDateFilter ? "INNER JOIN (" : "LEFT JOIN (");
                sql.append("SELECT song_id, COUNT(*) as play_count FROM Play p WHERE 1=1 ");
                sql.append(accountFilterClause);
                sql.append(listenedDateFilterClause);
                sql.append(" GROUP BY song_id) play_stats ON play_stats.song_id = s.id ");
            }
            
            sql.append("WHERE 1=1 ");
        }
        
        List<Object> params = new ArrayList<>();
        
        // Add account params for play_stats subquery
        if (playCountMin != null || playCountMax != null || hasListenedDateFilter) {
            params.addAll(accountParams);
            params.addAll(listenedDateParams);
        }
        
        // Account params for main query if using includes mode
        if (accounts != null && !accounts.isEmpty() && "includes".equalsIgnoreCase(accountMode)) {
            params.addAll(accounts);
        }
        
        // Name filter with accent-insensitive search
        if (name != null && !name.trim().isEmpty()) {
            sql.append(" AND ").append(library.util.StringNormalizer.sqlNormalizeColumn("s.name")).append(" LIKE ?");
            params.add("%" + library.util.StringNormalizer.normalizeForSearch(name) + "%");
        }
        
        ArtistFilterMode.appendSqlFilter(sql, params, "ar.id", artistName);

        appendFeaturedArtistFilter(sql, params, featuredArtistIds);
        
        // Album name filter
        if (albumName != null && !albumName.trim().isEmpty()) {
            sql.append(" AND ").append(library.util.StringNormalizer.sqlNormalizeColumn("al.name")).append(" LIKE ?");
            params.add("%" + library.util.StringNormalizer.normalizeForSearch(albumName) + "%");
        }
        
        // Gender filter (uses effective gender)
        String genderExpr = "COALESCE(s.override_gender_id, ar.gender_id)";
        library.util.SqlFilterHelper.appendIdFilter(sql, params, genderExpr, genderIds, genderMode);
        
        // Genre filter
        String genreExpr = "COALESCE(s.override_genre_id, al.override_genre_id, ar.genre_id)";
        library.util.SqlFilterHelper.appendIdFilter(sql, params, genreExpr, genreIds, genreMode);
        
        // Subgenre filter
        String subgenreExpr = "COALESCE(s.override_subgenre_id, al.override_subgenre_id, ar.subgenre_id)";
        library.util.SqlFilterHelper.appendIdFilter(sql, params, subgenreExpr, subgenreIds, subgenreMode);
        
        // Language filter
        String languageExpr = "COALESCE(s.override_language_id, al.override_language_id, ar.language_id)";
        library.util.SqlFilterHelper.appendIdFilter(sql, params, languageExpr, languageIds, languageMode);
        
        // Ethnicity filter
        library.util.SqlFilterHelper.appendIdFilter(sql, params, "ar.ethnicity_id", ethnicityIds, ethnicityMode);
        
        // Country filter
        library.util.SqlFilterHelper.appendStringFilter(sql, params, "ar.country", countries, countryMode);

        // Tag filter
        library.util.SqlFilterHelper.appendTagFilter(sql, params, "s.id", "SongTag", "song_id", tagIds, tagMode);
        
        // Release date filter
        library.util.SqlFilterHelper.appendDateFilter(sql, params, "COALESCE(s.release_date, al.release_date)", releaseDate, releaseDateFrom, releaseDateTo, releaseDateMode);
        
        // First listened date filter
        String firstListenedSubquery = "(SELECT MIN(p.play_date) FROM Play p WHERE p.song_id = s.id)";
        library.util.SqlFilterHelper.appendDateFilter(sql, params, firstListenedSubquery, firstListenedDate, firstListenedDateFrom, firstListenedDateTo, firstListenedDateMode);
        
        // Last listened date filter
        String lastListenedSubquery = "(SELECT MAX(p.play_date) FROM Play p WHERE p.song_id = s.id)";
        library.util.SqlFilterHelper.appendDateFilter(sql, params, lastListenedSubquery, lastListenedDate, lastListenedDateFrom, lastListenedDateTo, lastListenedDateMode);
        
        // Birth date filter
        library.util.SqlFilterHelper.appendDateFilter(sql, params, "ar.birth_date", birthDate, birthDateFrom, birthDateTo, birthDateMode);
        
        // Death date filter
        library.util.SqlFilterHelper.appendDateFilter(sql, params, "ar.death_date", deathDate, deathDateFrom, deathDateTo, deathDateMode);
        
        // Organized filter
        if (organized != null && !organized.isEmpty()) {
            if ("true".equalsIgnoreCase(organized)) {
                sql.append(" AND s.organized = 1");
            } else if ("false".equalsIgnoreCase(organized)) {
                sql.append(" AND (s.organized = 0 OR s.organized IS NULL)");
            }
        }
        
        // Is single filter
        if (isSingle != null && !isSingle.isEmpty()) {
            if ("true".equalsIgnoreCase(isSingle)) {
                sql.append(" AND s.is_single = 1");
            } else if ("false".equalsIgnoreCase(isSingle)) {
                sql.append(" AND (s.is_single = 0 OR s.is_single IS NULL)");
            }
        }
        
        // Is band filter
        if (isBand != null && !isBand.isEmpty()) {
            if ("true".equalsIgnoreCase(isBand)) {
                sql.append(" AND ar.is_band = 1");
            } else if ("false".equalsIgnoreCase(isBand)) {
                sql.append(" AND ar.is_band = 0");
            }
        }
        
        // Image count filter
        if (imageCountMin != null) {
            sql.append(" AND ((CASE WHEN s.single_cover IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM SongImage WHERE song_id = s.id)) >= ?");
            params.add(imageCountMin);
        }
        if (imageCountMax != null) {
            sql.append(" AND ((CASE WHEN s.single_cover IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM SongImage WHERE song_id = s.id)) <= ?");
            params.add(imageCountMax);
        }
        
        // Has Featured Artists filter
        if (hasFeaturedArtists != null && !hasFeaturedArtists.isEmpty()) {
            if ("true".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND EXISTS (SELECT 1 FROM SongFeaturedArtist sfa WHERE sfa.song_id = s.id)");
            } else if ("false".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND NOT EXISTS (SELECT 1 FROM SongFeaturedArtist sfa WHERE sfa.song_id = s.id)");
            }
        }
        
        // Age filter (artist's current age, or age at death if deceased)
        if (ageMin != null || ageMax != null) {
            String ageExpr = "CAST((julianday(COALESCE(ar.death_date, DATE('now'))) - julianday(ar.birth_date)) / 365.25 AS INTEGER)";
            if (ageMin != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND ").append(ageExpr).append(" >= ?");
                params.add(ageMin);
            }
            if (ageMax != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND ").append(ageExpr).append(" <= ?");
                params.add(ageMax);
            }
        }
        
        // Age at Release filter (artist's age when song was released)
        if (ageAtReleaseMin != null || ageAtReleaseMax != null) {
            String ageAtReleaseExpr = "CAST((julianday(COALESCE(s.release_date, al.release_date)) - julianday(ar.birth_date)) / 365.25 AS INTEGER)";
            if (ageAtReleaseMin != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND COALESCE(s.release_date, al.release_date) IS NOT NULL AND ").append(ageAtReleaseExpr).append(" >= ?");
                params.add(ageAtReleaseMin);
            }
            if (ageAtReleaseMax != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND COALESCE(s.release_date, al.release_date) IS NOT NULL AND ").append(ageAtReleaseExpr).append(" <= ?");
                params.add(ageAtReleaseMax);
            }
        }
        
        // iTunes filter (pre-computed ID set via json_each)
        SqlFilterHelper.appendItunesIdFilter(sql, params, "s.id", itunesIdsJson, inItunes);
        
        // Play count filter
        if (playCountMin != null) {
            sql.append(" AND COALESCE(play_stats.play_count, 0) >= ?");
            params.add(playCountMin);
        }
        if (playCountMax != null) {
            sql.append(" AND COALESCE(play_stats.play_count, 0) <= ?");
            params.add(playCountMax);
        }

        // Track number filter
        if (trackNumberMode != null && !trackNumberMode.isEmpty()) {
            if ("isnull".equalsIgnoreCase(trackNumberMode)) {
                sql.append(" AND s.track_number IS NULL");
            } else if ("isnotnull".equalsIgnoreCase(trackNumberMode)) {
                sql.append(" AND s.track_number IS NOT NULL");
            } else if (trackNumber != null) {
                sql.append(" AND s.track_number = ?");
                params.add(trackNumber);
            }
        } else if (trackNumber != null) {
            sql.append(" AND s.track_number = ?");
            params.add(trackNumber);
        }
        
        // Length filter (song length_seconds)
        if (lengthMode != null && !lengthMode.isEmpty()) {
            if ("null".equalsIgnoreCase(lengthMode) || "zero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND (s.length_seconds IS NULL OR s.length_seconds = 0)");
            } else if ("notnull".equalsIgnoreCase(lengthMode) || "nonzero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND (s.length_seconds IS NOT NULL AND s.length_seconds > 0)");
            } else if ("lt".equalsIgnoreCase(lengthMode) && lengthMax != null) {
                sql.append(" AND s.length_seconds < ?");
                params.add(lengthMax);
            } else if ("gt".equalsIgnoreCase(lengthMode) && lengthMin != null) {
                sql.append(" AND s.length_seconds > ?");
                params.add(lengthMin);
            } else {
                if (lengthMin != null) {
                    sql.append(" AND s.length_seconds >= ?");
                    params.add(lengthMin);
                }
                if (lengthMax != null) {
                    sql.append(" AND s.length_seconds <= ?");
                    params.add(lengthMax);
                }
            }
        }
        
        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "s.id", "song", "weekly", "weeks",
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartDateFrom, weeklyChartDateTo, weeklyChartSeason,
                weeklyChartPeakWeeks, weeklyChartPeakWeeksMode);

        appendSongTrlFilter(sql, params, trlPeak, trlPeakMode, trlDays, trlDaysAtPeak, trlDaysAtPeakMode, trlDateFrom, trlDateTo);
        appendSongVatosCuntdownFilter(sql, params, vatosCuntdownPeak, vatosCuntdownPeakMode, vatosCuntdownDays, vatosCuntdownDaysAtPeak, vatosCuntdownDaysAtPeakMode, vatosCuntdownDateFrom, vatosCuntdownDateTo);
        appendSongBillboardFilter(sql, params, billboardPeak, billboardPeakMode, billboardWeeks, billboardWeeksAtPeak, billboardWeeksAtPeakMode, billboardDateFrom, billboardDateTo);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "s.id", "song", "seasonal", "seasons",
                seasonalChartPeak, seasonalChartSeasons, seasonalChartDateFrom, seasonalChartDateTo, seasonalChartSeason);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "s.id", "song", "yearly", "years",
                yearlyChartPeak, yearlyChartYears, yearlyChartDateFrom, yearlyChartDateTo, null);
        
        sql.append(" GROUP BY ").append(BREAKDOWN_KEYS);
        return BreakdownRows.collect(jdbcTemplate, sql.toString(), params);
    }
    
    
    private void appendSongTrlFilter(StringBuilder sql, List<Object> params, Integer peak, String peakMode,
                                     Integer days, Integer daysAtPeak, String daysAtPeakMode,
                                     String dateFrom, String dateTo) {
        if (peak == null && days == null && daysAtPeak == null && !SqlFilterHelper.hasValue(dateFrom) && !SqlFilterHelper.hasValue(dateTo)) {
            return;
        }

        sql.append(" AND EXISTS (SELECT 1 FROM (");
        sql.append("SELECT MIN(ce.position) as peak, COUNT(DISTINCT ce.chart_date) as days ");
        sql.append("FROM trl_chart_entry ce ");
        sql.append("INNER JOIN trl_debut td ON td.id = ce.debut_id ");
        sql.append("WHERE td.song_id = s.id");
        SqlFilterHelper.appendDateRangeBounds(sql, params, "ce.chart_date", dateFrom, dateTo);
        sql.append(") countdown_stats WHERE countdown_stats.days > 0");
        if (peak != null) {
            SqlFilterHelper.appendChartPeakComparison(sql, params, "countdown_stats.peak", peak, peakMode);
        }
        if (days != null) {
            sql.append(" AND countdown_stats.days >= ?");
            params.add(days);
        }
        sql.append(")");
        if (daysAtPeak != null) {
            sql.append(" AND EXISTS (SELECT 1 FROM (");
            sql.append("SELECT ce.position, COUNT(DISTINCT ce.chart_date) as days_at_peak ");
            sql.append("FROM trl_chart_entry ce ");
            sql.append("INNER JOIN trl_debut td ON td.id = ce.debut_id ");
            sql.append("WHERE td.song_id = s.id");
            SqlFilterHelper.appendDateRangeBounds(sql, params, "ce.chart_date", dateFrom, dateTo);
            sql.append(" GROUP BY ce.position ORDER BY ce.position ASC LIMIT 1");
            sql.append(") peak_stats WHERE 1=1");
            SqlFilterHelper.appendNumericComparison(sql, params, "peak_stats.days_at_peak", daysAtPeak, daysAtPeakMode, ">=");
            sql.append(")");
        }
    }

    private void appendSongVatosCuntdownFilter(StringBuilder sql, List<Object> params, Integer peak, String peakMode,
                                               Integer days, Integer daysAtPeak, String daysAtPeakMode,
                                               String dateFrom, String dateTo) {
        if (peak == null && days == null && daysAtPeak == null && !SqlFilterHelper.hasValue(dateFrom) && !SqlFilterHelper.hasValue(dateTo)) {
            return;
        }

        sql.append(" AND EXISTS (SELECT 1 FROM (");
        sql.append("SELECT MIN(e.position) as peak, COUNT(DISTINCT e.chart_date) as days ");
        sql.append("FROM vatos_cuntdown_entry e ");
        sql.append("WHERE e.song_id = s.id AND e.is_close_call = 0");
        SqlFilterHelper.appendDateRangeBounds(sql, params, "e.chart_date", dateFrom, dateTo);
        sql.append(") countdown_stats WHERE countdown_stats.days > 0");
        if (peak != null) {
            SqlFilterHelper.appendChartPeakComparison(sql, params, "countdown_stats.peak", peak, peakMode);
        }
        if (days != null) {
            sql.append(" AND countdown_stats.days >= ?");
            params.add(days);
        }
        sql.append(")");
        if (daysAtPeak != null) {
            sql.append(" AND EXISTS (SELECT 1 FROM (");
            sql.append("SELECT e.position, COUNT(DISTINCT e.chart_date) as days_at_peak ");
            sql.append("FROM vatos_cuntdown_entry e ");
            sql.append("WHERE e.song_id = s.id AND e.is_close_call = 0");
            SqlFilterHelper.appendDateRangeBounds(sql, params, "e.chart_date", dateFrom, dateTo);
            sql.append(" GROUP BY e.position ORDER BY e.position ASC LIMIT 1");
            sql.append(") peak_stats WHERE 1=1");
            SqlFilterHelper.appendNumericComparison(sql, params, "peak_stats.days_at_peak", daysAtPeak, daysAtPeakMode, ">=");
            sql.append(")");
        }
    }

    private void appendSongBillboardFilter(StringBuilder sql, List<Object> params, Integer peak, String peakMode,
                                           Integer weeks, Integer weeksAtPeak, String weeksAtPeakMode,
                                           String dateFrom, String dateTo) {
        if (peak == null && weeks == null && weeksAtPeak == null && !SqlFilterHelper.hasValue(dateFrom) && !SqlFilterHelper.hasValue(dateTo)) {
            return;
        }

        sql.append(" AND EXISTS (SELECT 1 FROM (");
        sql.append("SELECT MIN(b.position) as peak, COUNT(DISTINCT b.chart_date) as weeks ");
        sql.append("FROM billboard_hot100_entry b ");
        sql.append("WHERE b.song_id = s.id");
        SqlFilterHelper.appendDateRangeBounds(sql, params, "b.chart_date", dateFrom, dateTo);
        sql.append(") countdown_stats WHERE countdown_stats.weeks > 0");
        if (peak != null) {
            SqlFilterHelper.appendChartPeakComparison(sql, params, "countdown_stats.peak", peak, peakMode);
        }
        if (weeks != null) {
            sql.append(" AND countdown_stats.weeks >= ?");
            params.add(weeks);
        }
        sql.append(")");
        if (weeksAtPeak != null) {
            sql.append(" AND EXISTS (SELECT 1 FROM (");
            sql.append("SELECT b.position, COUNT(DISTINCT b.chart_date) as weeks_at_peak ");
            sql.append("FROM billboard_hot100_entry b ");
            sql.append("WHERE b.song_id = s.id");
            SqlFilterHelper.appendDateRangeBounds(sql, params, "b.chart_date", dateFrom, dateTo);
            sql.append(" GROUP BY b.position ORDER BY b.position ASC LIMIT 1");
            sql.append(") peak_stats WHERE 1=1");
            SqlFilterHelper.appendNumericComparison(sql, params, "peak_stats.weeks_at_peak", weeksAtPeak, weeksAtPeakMode, ">=");
            sql.append(")");
        }
    }
    
}
