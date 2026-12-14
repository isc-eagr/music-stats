package library.repository;

import library.dto.AlbumStatsQuery;
import library.dto.CatalogBreakdownCounts;
import library.dto.AlbumStatsRow;
import library.dto.AlbumFullListenStats;
import library.service.AlbumFullListenCalculator;
import library.util.RandomSortUtils;
import library.util.SqlFilterHelper;
import library.util.ArtistFilterMode;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

@Repository
public class AlbumRepository {
    
    private final JdbcTemplate jdbcTemplate;
    private final AlbumFullListenCalculator fullListenCalculator;
    
    public AlbumRepository(JdbcTemplate jdbcTemplate, AlbumFullListenCalculator fullListenCalculator) {
        this.jdbcTemplate = jdbcTemplate;
        this.fullListenCalculator = fullListenCalculator;
    }
    
    public List<AlbumStatsRow> findAlbumsWithStats(AlbumStatsQuery query) {
        String name = query.name();
        List<Integer> artistName = query.artistName();
        List<Integer> featuredArtistIds = query.featuredArtistIds();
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
        Integer songCountMin = query.songCountMin();
        Integer songCountMax = query.songCountMax();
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
        Integer seasonalChartPeak = query.seasonalChartPeak();
        Integer seasonalChartSeasons = query.seasonalChartSeasons();
        String seasonalChartDateFrom = query.seasonalChartDateFrom();
        String seasonalChartDateTo = query.seasonalChartDateTo();
        String seasonalChartSeason = query.seasonalChartSeason();
        Integer yearlyChartPeak = query.yearlyChartPeak();
        Integer yearlyChartYears = query.yearlyChartYears();
        String yearlyChartDateFrom = query.yearlyChartDateFrom();
        String yearlyChartDateTo = query.yearlyChartDateTo();
        String firstFullListenDate = query.firstFullListenDate();
        String firstFullListenDateFrom = query.firstFullListenDateFrom();
        String firstFullListenDateTo = query.firstFullListenDateTo();
        String firstFullListenDateMode = query.firstFullListenDateMode();
        String lastFullListenDate = query.lastFullListenDate();
        String lastFullListenDateFrom = query.lastFullListenDateFrom();
        String lastFullListenDateTo = query.lastFullListenDateTo();
        String lastFullListenDateMode = query.lastFullListenDateMode();
        Integer fullAlbumPlaysMin = query.fullAlbumPlaysMin();
        Integer fullAlbumPlaysMax = query.fullAlbumPlaysMax();
        Integer itunesPresenceMin = query.itunesPresenceMin();
        Integer itunesPresenceMax = query.itunesPresenceMax();
        String itunesSongIdsJson = query.itunesSongIdsJson();
        String sortBy = query.sortBy();
        String sortDir = query.sortDir();
        String sortBy2 = query.sortBy2();
        String sortDir2 = query.sortDir2();
        String sortBy3 = query.sortBy3();
        String sortDir3 = query.sortDir3();
        int limit = query.limit();
        int offset = query.offset();
        boolean needsFullListen = query.includeFullListenStats()
                || isFullListenSort(sortBy) || isFullListenSort(sortBy2) || isFullListenSort(sortBy3)
                || (firstFullListenDateMode != null && !firstFullListenDateMode.isEmpty())
                || (lastFullListenDateMode != null && !lastFullListenDateMode.isEmpty())
                || fullAlbumPlaysMin != null || fullAlbumPlaysMax != null;
        boolean needsExtendedStats = query.includeExtendedStats()
                || requiresExtendedStatsForSort(sortBy, sortBy2, sortBy3);
        boolean needsCatalogBreakdown = query.includeExtendedStats()
                || usesAlbumSort(sortBy, sortBy2, sortBy3,
                "featured_artist_count", "solo_songs", "songs_with_features");
        String fullListenStatsJson = needsFullListen ? buildFullListenStatsJson() : null;
        boolean needsItunesJoin = (itunesPresenceMin != null || itunesPresenceMax != null
                || usesAlbumSort(sortBy, sortBy2, sortBy3, "itunes_presence"));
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
        
        StringBuilder sql = new StringBuilder();
        if (needsFullListen) {
            sql.append(fullListenStatsCte());
        }
        sql.append("""
            SELECT 
                a.id,
                a.name,
                ar.name as artist_name,
                ar.id as artist_id,
                COALESCE(a.override_genre_id, ar.genre_id) as genre_id,
                COALESCE(g_override.name, g_artist.name) as genre_name,
                COALESCE(a.override_subgenre_id, ar.subgenre_id) as subgenre_id,
                COALESCE(sg_override.name, sg_artist.name) as subgenre_name,
                COALESCE(a.override_language_id, ar.language_id) as language_id,
                COALESCE(l_override.name, l_artist.name) as language_name,
                ar.ethnicity_id as ethnicity_id,
                e.name as ethnicity_name,
                CAST(strftime('%Y', a.release_date) AS TEXT) as release_year,
                a.release_date as release_date,
                COALESCE(song_stats.song_count, 0) as song_count,
                COALESCE(song_stats.album_length, 0) as album_length,
                CASE WHEN a.image IS NOT NULL OR EXISTS (SELECT 1 FROM AlbumImage ai WHERE ai.album_id = a.id) THEN 1 ELSE 0 END as has_image,
                gender.name as gender_name,
                ar.gender_id as gender_id,
                COALESCE(play_stats.play_count, 0) as play_count,
                COALESCE(play_stats.vatito_play_count, 0) as vatito_play_count,
                COALESCE(play_stats.robertlover_play_count, 0) as robertlover_play_count,
                COALESCE(play_stats.time_listened, 0) as time_listened,
                play_stats.first_listened,
                play_stats.last_listened,
                COALESCE(consistency_stats.days_listened, 0) as days_listened,
                COALESCE(consistency_stats.weeks_listened, 0) as weeks_listened,
                COALESCE(consistency_stats.months_listened, 0) as months_listened,
                COALESCE(consistency_stats.years_listened, 0) as years_listened,
                ar.country as country,
                a.organized,
                ar.birth_date,
                ar.death_date,
                ((CASE WHEN a.image IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM AlbumImage WHERE album_id = a.id)) as image_count,
                __CHART_STATS_COLUMNS__
                __CATALOG_BREAKDOWN_COLUMNS__
                CASE WHEN ar.birth_date IS NOT NULL AND a.release_date IS NOT NULL THEN CAST((julianday(a.release_date) - julianday(ar.birth_date)) / 365.25 AS INTEGER) ELSE NULL END as age_at_release,
            """.replace("__CHART_STATS_COLUMNS__", albumChartStatsColumns(needsExtendedStats))
                    .replace("__CATALOG_BREAKDOWN_COLUMNS__", albumCatalogBreakdownColumns(needsCatalogBreakdown)));
        if (needsFullListen) {
            sql.append("    lfl.first_full_listen_date,\n");
            sql.append("    lfl.last_full_listen_date,\n");
            sql.append("    COALESCE(lfl.full_album_plays, 0) AS full_album_plays,\n");
        } else {
            sql.append("    NULL AS first_full_listen_date,\n");
            sql.append("    NULL AS last_full_listen_date,\n");
            sql.append("    0 AS full_album_plays,\n");
        }
        if (needsItunesJoin) {
            sql.append("    CAST(COALESCE(itunes_stats.itunes_song_count, 0) AS REAL) * 100.0 / NULLIF(COALESCE(song_stats.song_count, 0), 0) as itunes_presence_ratio\n");
        } else {
            sql.append("    NULL as itunes_presence_ratio\n");
        }
        sql.append("""
            FROM Album a
            LEFT JOIN Artist ar ON a.artist_id = ar.id
            LEFT JOIN Gender gender ON ar.gender_id = gender.id
            LEFT JOIN Genre g_override ON a.override_genre_id = g_override.id
            LEFT JOIN Genre g_artist ON ar.genre_id = g_artist.id
            LEFT JOIN SubGenre sg_override ON a.override_subgenre_id = sg_override.id
            LEFT JOIN SubGenre sg_artist ON ar.subgenre_id = sg_artist.id
            LEFT JOIN Language l_override ON a.override_language_id = l_override.id
            LEFT JOIN Language l_artist ON ar.language_id = l_artist.id
            LEFT JOIN Ethnicity e ON ar.ethnicity_id = e.id
            LEFT JOIN (SELECT album_id, COUNT(*) as song_count, SUM(length_seconds) as album_length FROM Song GROUP BY album_id) song_stats ON song_stats.album_id = a.id
            """);
        if (needsCatalogBreakdown) {
            sql.append("LEFT JOIN (SELECT s.album_id, COUNT(DISTINCT sfa.artist_id) as featured_artist_count FROM Song s INNER JOIN SongFeaturedArtist sfa ON s.id = sfa.song_id WHERE s.album_id IS NOT NULL GROUP BY s.album_id) album_fac ON album_fac.album_id = a.id\n");
            sql.append("LEFT JOIN (SELECT s.album_id, COUNT(*) as solo_song_count FROM Song s WHERE s.album_id IS NOT NULL AND s.id NOT IN (SELECT sfa.song_id FROM SongFeaturedArtist sfa) GROUP BY s.album_id) album_solo ON album_solo.album_id = a.id\n");
            sql.append("LEFT JOIN (SELECT s.album_id, COUNT(*) as featured_song_count FROM Song s WHERE s.album_id IS NOT NULL AND s.id IN (SELECT sfa.song_id FROM SongFeaturedArtist sfa) GROUP BY s.album_id) album_feat ON album_feat.album_id = a.id\n");
        }
        if (needsItunesJoin) {
            sql.append("LEFT JOIN (SELECT album_id, COUNT(*) as itunes_song_count FROM Song WHERE id IN (SELECT value FROM json_each(?)) AND album_id IS NOT NULL GROUP BY album_id) itunes_stats ON itunes_stats.album_id = a.id\n");
        }
        if (needsFullListen) {
            sql.append("LEFT JOIN last_full_listen lfl ON lfl.album_id = a.id\n");
        }
        
        // Use INNER JOIN when account filter is includes mode OR when listened date filter is active (for better performance)
        boolean hasListenedDateFilter = listenedDateFilterClause.length() > 0;
        String playStatsJoinType = ((accounts != null && !accounts.isEmpty() && "includes".equalsIgnoreCase(accountMode)) || hasListenedDateFilter) ? "INNER JOIN" : "LEFT JOIN";
        // Two-level aggregation: inner by song_id (covering index scan on idx_play_cover_plays),
        // outer by album_id. Avoids a per-row Play->Song heap lookup.
        sql.append(playStatsJoinType).append(""" 
             (
                SELECT
                    s.album_id,
                    SUM(ps.play_count) as play_count,
                    SUM(ps.vatito_play_count) as vatito_play_count,
                    SUM(ps.robertlover_play_count) as robertlover_play_count,
                    SUM(CAST(s.length_seconds AS INTEGER) * ps.play_count) as time_listened,
                    MIN(ps.first_listened) as first_listened,
                    MAX(ps.last_listened) as last_listened
                FROM Song s
                JOIN (
                    SELECT p.song_id,
                           COUNT(*) as play_count,
                           SUM(CASE WHEN p.account = 'vatito' THEN 1 ELSE 0 END) as vatito_play_count,
                           SUM(CASE WHEN p.account = 'robertlover' THEN 1 ELSE 0 END) as robertlover_play_count,
                           MIN(p.play_date) as first_listened,
                           MAX(p.play_date) as last_listened
                    FROM Play p
                    WHERE 1=1 """);
        sql.append(accountFilterClause);
        sql.append(listenedDateFilterClause);
        sql.append("""
                    GROUP BY p.song_id
                ) ps ON ps.song_id = s.id
                WHERE s.album_id IS NOT NULL
                GROUP BY s.album_id
            ) play_stats ON play_stats.album_id = a.id
            LEFT JOIN (
                SELECT
                    s.album_id,
                    COUNT(DISTINCT DATE(p.play_date)) as days_listened,
                    COUNT(DISTINCT strftime('%Y-%W', p.play_date)) as weeks_listened,
                    COUNT(DISTINCT strftime('%Y-%m', p.play_date)) as months_listened,
                    COUNT(DISTINCT strftime('%Y', p.play_date)) as years_listened
                FROM Song s
                JOIN Play p ON p.song_id = s.id
                WHERE s.album_id IS NOT NULL
            """);
        if (needsExtendedStats) {
            sql.append(" AND 1=1\n");
            sql.append(accountFilterClause);
            sql.append(listenedDateFilterClause);
        } else {
            sql.append(" AND 0=1\n");
        }
        sql.append("""
                GROUP BY s.album_id
            ) consistency_stats ON consistency_stats.album_id = a.id
            WHERE 1=1
            """);
        
        List<Object> params = new ArrayList<>();
        if (needsFullListen) {
            params.add(fullListenStatsJson);
        }
        // itunes_stats JOIN appears before play_stats in SQL, so its ? must come first (when join is active)
        if (needsItunesJoin) {
            params.add(itunesSongIdsJson != null ? itunesSongIdsJson : "[]");
        }
        // Add account params and listened date params for play_stats subquery
        params.addAll(accountParams);
        params.addAll(listenedDateParams);
        if (needsExtendedStats) {
            params.addAll(accountParams);
            params.addAll(listenedDateParams);
        }
        
        // Name filters with accent-insensitive search
        if (name != null && !name.trim().isEmpty()) {
            sql.append(" AND ").append(library.util.StringNormalizer.sqlNormalizeColumn("a.name")).append(" LIKE ?");
            params.add("%" + library.util.StringNormalizer.normalizeForSearch(name) + "%");
        }
        
        ArtistFilterMode.appendSqlFilter(sql, params, "ar.id", artistName);

        appendFeaturedArtistFilter(sql, params, featuredArtistIds);
        
        if (genreMode != null) {
            String placeholders = genreIds != null ? String.join(",", genreIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(genreMode)) {
                sql.append(" AND ((a.override_genre_id IS NULL) AND (ar.genre_id IS NULL))");
            } else if ("isnotnull".equals(genreMode)) {
                sql.append(" AND (a.override_genre_id IS NOT NULL OR ar.genre_id IS NOT NULL)");
            } else if (genreIds != null && !genreIds.isEmpty()) {
                if ("includes".equals(genreMode)) {
                    sql.append(" AND ((a.override_genre_id IN (").append(placeholders).append(") ) OR (a.override_genre_id IS NULL AND ar.genre_id IN (").append(placeholders).append(") ))");
                    params.addAll(genreIds);
                    params.addAll(genreIds);
                } else if ("excludes".equals(genreMode)) {
                    sql.append(" AND (COALESCE(a.override_genre_id, ar.genre_id) NOT IN (").append(placeholders).append(") OR COALESCE(a.override_genre_id, ar.genre_id) IS NULL)");
                    params.addAll(genreIds);
                }
            }
        }
        
        if (subgenreMode != null) {
            String placeholders = subgenreIds != null ? String.join(",", subgenreIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(subgenreMode)) {
                sql.append(" AND ((a.override_subgenre_id IS NULL) AND (ar.subgenre_id IS NULL))");
            } else if ("isnotnull".equals(subgenreMode)) {
                sql.append(" AND (a.override_subgenre_id IS NOT NULL OR ar.subgenre_id IS NOT NULL)");
            } else if (subgenreIds != null && !subgenreIds.isEmpty()) {
                if ("includes".equals(subgenreMode)) {
                    sql.append(" AND ((a.override_subgenre_id IN (").append(placeholders).append(") ) OR (a.override_subgenre_id IS NULL AND ar.subgenre_id IN (").append(placeholders).append(") ))");
                    params.addAll(subgenreIds);
                    params.addAll(subgenreIds);
                } else if ("excludes".equals(subgenreMode)) {
                    sql.append(" AND (COALESCE(a.override_subgenre_id, ar.subgenre_id) NOT IN (").append(placeholders).append(") OR COALESCE(a.override_subgenre_id, ar.subgenre_id) IS NULL)");
                    params.addAll(subgenreIds);
                }
            }
        }
        
        // Language filter with override inheritance: album -> artist
        if (languageMode != null) {
            String placeholders = languageIds != null ? String.join(",", languageIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(languageMode)) {
                sql.append(" AND ((a.override_language_id IS NULL) AND (ar.language_id IS NULL))");
            } else if ("isnotnull".equals(languageMode)) {
                sql.append(" AND (a.override_language_id IS NOT NULL OR ar.language_id IS NOT NULL)");
            } else if (languageIds != null && !languageIds.isEmpty()) {
                if ("includes".equals(languageMode)) {
                    sql.append(" AND ((a.override_language_id IN (").append(placeholders).append(") ) OR (a.override_language_id IS NULL AND ar.language_id IN (").append(placeholders).append(") ))");
                    params.addAll(languageIds);
                    params.addAll(languageIds);
                } else if ("excludes".equals(languageMode)) {
                    sql.append(" AND (COALESCE(a.override_language_id, ar.language_id) NOT IN (").append(placeholders).append(") OR COALESCE(a.override_language_id, ar.language_id) IS NULL)");
                    params.addAll(languageIds);
                }
            }
        }
        
        // Gender filter - from artist only (no album override for gender)
        if (genderMode != null) {
            String placeholders = genderIds != null ? String.join(",", genderIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(genderMode)) {
                sql.append(" AND ar.gender_id IS NULL");
            } else if ("isnotnull".equals(genderMode)) {
                sql.append(" AND ar.gender_id IS NOT NULL");
            } else if (genderIds != null && !genderIds.isEmpty()) {
                if ("includes".equals(genderMode)) {
                    sql.append(" AND ar.gender_id IN (").append(placeholders).append(")");
                    params.addAll(genderIds);
                } else if ("excludes".equals(genderMode)) {
                    sql.append(" AND (ar.gender_id NOT IN (").append(placeholders).append(") OR ar.gender_id IS NULL)");
                    params.addAll(genderIds);
                }
            }
        }
        
        // Ethnicity filter - from artist only (no album override for ethnicity)
        if (ethnicityMode != null) {
            String placeholders = ethnicityIds != null ? String.join(",", ethnicityIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(ethnicityMode)) {
                sql.append(" AND ar.ethnicity_id IS NULL");
            } else if ("isnotnull".equals(ethnicityMode)) {
                sql.append(" AND ar.ethnicity_id IS NOT NULL");
            } else if (ethnicityIds != null && !ethnicityIds.isEmpty()) {
                if ("includes".equals(ethnicityMode)) {
                    sql.append(" AND ar.ethnicity_id IN (").append(placeholders).append(")");
                    params.addAll(ethnicityIds);
                } else if ("excludes".equals(ethnicityMode)) {
                    sql.append(" AND (ar.ethnicity_id NOT IN (").append(placeholders).append(") OR ar.ethnicity_id IS NULL)");
                    params.addAll(ethnicityIds);
                }
            }
        }
        
        // Country filter - always from artist (no overrides for country)
        if (countryMode != null) {
            String placeholders = countries != null ? String.join(",", countries.stream().map(c -> "?").toList()) : null;
            if ("isnull".equals(countryMode)) {
                sql.append(" AND ar.country IS NULL");
            } else if ("isnotnull".equals(countryMode)) {
                sql.append(" AND ar.country IS NOT NULL");
            } else if (countries != null && !countries.isEmpty()) {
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
        SqlFilterHelper.appendTagFilter(sql, params, "a.id", "AlbumTag", "album_id", tagIds, tagMode);
        
        // Release Date filter
        if (releaseDateMode != null && !releaseDateMode.isEmpty()) {
            switch (releaseDateMode) {
                case "isnull":
                    sql.append(" AND a.release_date IS NULL");
                    break;
                case "isnotnull":
                    sql.append(" AND a.release_date IS NOT NULL");
                    break;
                case "exact":
                    if (releaseDate != null && !releaseDate.isEmpty()) {
                        sql.append(" AND DATE(a.release_date) = ?");
                        params.add(releaseDate);
                    }
                    break;
                case "gte":
                    if (releaseDate != null && !releaseDate.isEmpty()) {
                        sql.append(" AND DATE(a.release_date) >= ?");
                        params.add(releaseDate);
                    }
                    break;
                case "lte":
                    if (releaseDate != null && !releaseDate.isEmpty()) {
                        sql.append(" AND DATE(a.release_date) <= ?");
                        params.add(releaseDate);
                    }
                    break;
                case "between":
                    if (releaseDateFrom != null && !releaseDateFrom.isEmpty()) {
                        sql.append(" AND DATE(a.release_date) >= ?");
                        params.add(releaseDateFrom);
                    }
                    if (releaseDateTo != null && !releaseDateTo.isEmpty()) {
                        sql.append(" AND DATE(a.release_date) <= ?");
                        params.add(releaseDateTo);
                    }
                    break;
            }
        }
        
        // First Listened Date filter
        if (firstListenedDateMode != null && !firstListenedDateMode.isEmpty()) {
            String subquery = "(SELECT MIN(p.play_date) FROM Play p WHERE p.song_id IN (SELECT id FROM Song WHERE album_id = a.id))";
            switch (firstListenedDateMode) {
                case "exact":
                    if (firstListenedDate != null && !firstListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") = ?");
                        params.add(firstListenedDate);
                    }
                    break;
                case "gte":
                    if (firstListenedDate != null && !firstListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") >= ?");
                        params.add(firstListenedDate);
                    }
                    break;
                case "lte":
                    if (firstListenedDate != null && !firstListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") <= ?");
                        params.add(firstListenedDate);
                    }
                    break;
                case "between":
                    if (firstListenedDateFrom != null && !firstListenedDateFrom.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") >= ?");
                        params.add(firstListenedDateFrom);
                    }
                    if (firstListenedDateTo != null && !firstListenedDateTo.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") <= ?");
                        params.add(firstListenedDateTo);
                    }
                    break;
            }
        }
        
        // Last Listened Date filter
        if (lastListenedDateMode != null && !lastListenedDateMode.isEmpty()) {
            String subquery = "(SELECT MAX(p.play_date) FROM Play p WHERE p.song_id IN (SELECT id FROM Song WHERE album_id = a.id))";
            switch (lastListenedDateMode) {
                case "exact":
                    if (lastListenedDate != null && !lastListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") = ?");
                        params.add(lastListenedDate);
                    }
                    break;
                case "gte":
                    if (lastListenedDate != null && !lastListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") >= ?");
                        params.add(lastListenedDate);
                    }
                    break;
                case "lte":
                    if (lastListenedDate != null && !lastListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") <= ?");
                        params.add(lastListenedDate);
                    }
                    break;
                case "between":
                    if (lastListenedDateFrom != null && !lastListenedDateFrom.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") >= ?");
                        params.add(lastListenedDateFrom);
                    }
                    if (lastListenedDateTo != null && !lastListenedDateTo.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") <= ?");
                        params.add(lastListenedDateTo);
                    }
                    break;
            }
        }
        

        appendFullListenDateFilter(sql, params, "first_full_listen_date",
                firstFullListenDate, firstFullListenDateFrom, firstFullListenDateTo, firstFullListenDateMode);

        // Last Full Listen Date filter for result rows
        if (lastFullListenDateMode != null && !lastFullListenDateMode.isEmpty()) {
            switch (lastFullListenDateMode) {
                case "isnull":
                    sql.append(" AND lfl.last_full_listen_date IS NULL");
                    break;
                case "isnotnull":
                    sql.append(" AND lfl.last_full_listen_date IS NOT NULL");
                    break;
                case "exact":
                    if (lastFullListenDate != null && !lastFullListenDate.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) = ?");
                        params.add(lastFullListenDate);
                    }
                    break;
                case "gte":
                    if (lastFullListenDate != null && !lastFullListenDate.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) >= ?");
                        params.add(lastFullListenDate);
                    }
                    break;
                case "lte":
                    if (lastFullListenDate != null && !lastFullListenDate.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) <= ?");
                        params.add(lastFullListenDate);
                    }
                    break;
                case "between":
                    if (lastFullListenDateFrom != null && !lastFullListenDateFrom.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) >= ?");
                        params.add(lastFullListenDateFrom);
                    }
                    if (lastFullListenDateTo != null && !lastFullListenDateTo.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) <= ?");
                        params.add(lastFullListenDateTo);
                    }
                    break;
            }
        }
        appendFullAlbumPlaysFilter(sql, params, fullAlbumPlaysMin, fullAlbumPlaysMax);

        // Organized filter
        if (organized != null && !organized.isEmpty()) {
            if ("true".equalsIgnoreCase(organized)) {
                sql.append(" AND a.organized = 1 ");
            } else if ("false".equalsIgnoreCase(organized)) {
                sql.append(" AND (a.organized = 0 OR a.organized IS NULL) ");
            }
        }
        
        // Image Count filter (counts primary image + gallery images)
        if (imageCountMin != null) {
            sql.append(" AND ((CASE WHEN a.image IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM AlbumImage WHERE album_id = a.id)) >= ? ");
            params.add(imageCountMin);
        }
        if (imageCountMax != null) {
            sql.append(" AND ((CASE WHEN a.image IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM AlbumImage WHERE album_id = a.id)) <= ? ");
            params.add(imageCountMax);
        }
        
        // Has Featured Artists filter (check if any song in the album has featured artists)
        if (hasFeaturedArtists != null && !hasFeaturedArtists.isEmpty()) {
            if ("true".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND EXISTS (SELECT 1 FROM SongFeaturedArtist sfa JOIN Song s ON sfa.song_id = s.id WHERE s.album_id = a.id) ");
            } else if ("false".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND NOT EXISTS (SELECT 1 FROM SongFeaturedArtist sfa JOIN Song s ON sfa.song_id = s.id WHERE s.album_id = a.id) ");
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
        SqlFilterHelper.appendItunesIdFilter(sql, params, "a.id", itunesIdsJson, inItunes);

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

        // Age at Release filter (artist's age when album was released)
        if (ageAtReleaseMin != null || ageAtReleaseMax != null) {
            String ageAtReleaseExpr = "CAST((julianday(a.release_date) - julianday(ar.birth_date)) / 365.25 AS INTEGER)";
            if (ageAtReleaseMin != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND a.release_date IS NOT NULL AND ").append(ageAtReleaseExpr).append(" >= ? ");
                params.add(ageAtReleaseMin);
            }
            if (ageAtReleaseMax != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND a.release_date IS NOT NULL AND ").append(ageAtReleaseExpr).append(" <= ? ");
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
        
        // Song count filter
        if (songCountMin != null) {
            sql.append(" AND (SELECT COUNT(*) FROM Song WHERE album_id = a.id) >= ? ");
            params.add(songCountMin);
        }
        if (songCountMax != null) {
            sql.append(" AND (SELECT COUNT(*) FROM Song WHERE album_id = a.id) <= ? ");
            params.add(songCountMax);
        }
        
        // Length filter (album_length in seconds)
        if (lengthMode != null && !lengthMode.isEmpty()) {
            if ("null".equalsIgnoreCase(lengthMode) || "zero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND (COALESCE(song_stats.album_length, 0) = 0) ");
            } else if ("notnull".equalsIgnoreCase(lengthMode) || "nonzero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND (COALESCE(song_stats.album_length, 0) > 0) ");
            } else if ("lt".equalsIgnoreCase(lengthMode) && lengthMax != null) {
                sql.append(" AND COALESCE(song_stats.album_length, 0) < ? ");
                params.add(lengthMax);
            } else if ("gt".equalsIgnoreCase(lengthMode) && lengthMin != null) {
                sql.append(" AND COALESCE(song_stats.album_length, 0) > ? ");
                params.add(lengthMin);
            } else {
                // Default "range" mode
                if (lengthMin != null) {
                    sql.append(" AND COALESCE(song_stats.album_length, 0) >= ? ");
                    params.add(lengthMin);
                }
                if (lengthMax != null) {
                    sql.append(" AND COALESCE(song_stats.album_length, 0) <= ? ");
                    params.add(lengthMax);
                }
            }
        }
        
        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.album_id", "a.id", "album", "weekly", "weeks",
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartDateFrom, weeklyChartDateTo, weeklyChartSeason,
                weeklyChartPeakWeeks, weeklyChartPeakWeeksMode);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.album_id", "a.id", "album", "seasonal", "seasons",
                seasonalChartPeak, seasonalChartSeasons, seasonalChartDateFrom, seasonalChartDateTo, seasonalChartSeason);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.album_id", "a.id", "album", "yearly", "years",
                yearlyChartPeak, yearlyChartYears, yearlyChartDateFrom, yearlyChartDateTo, null);
        
        // iTunes presence ratio filter
        if (itunesPresenceMin != null) {
            sql.append(" AND CAST(COALESCE(itunes_stats.itunes_song_count, 0) AS REAL) * 100.0 / NULLIF(COALESCE(song_stats.song_count, 0), 0) >= ? ");
            params.add(itunesPresenceMin);
        }
        if (itunesPresenceMax != null) {
            sql.append(" AND CAST(COALESCE(itunes_stats.itunes_song_count, 0) AS REAL) * 100.0 / NULLIF(COALESCE(song_stats.song_count, 0), 0) <= ? ");
            params.add(itunesPresenceMax);
        }
        
        appendAlbumSortOrder(sql, sortBy, sortDir, sortBy2, sortDir2, sortBy3, sortDir3, query.randomSeed());
        
        sql.append(" LIMIT ? OFFSET ?");
        params.add(limit);
        params.add(offset);
        
        return jdbcTemplate.query(sql.toString(), (rs, rowNum) -> AlbumStatsRow.from(rs), params.toArray());
    }

    private void appendFeaturedArtistFilter(StringBuilder sql, List<Object> params, List<Integer> featuredArtistIds) {
        if (featuredArtistIds == null || featuredArtistIds.isEmpty()) {
            return;
        }
        String placeholders = String.join(",", featuredArtistIds.stream().map(id -> "?").toList());
        sql.append(" AND EXISTS (SELECT 1 FROM Song featured_song ")
                .append("JOIN SongFeaturedArtist sfa ON sfa.song_id = featured_song.id ")
                .append("WHERE featured_song.album_id = a.id AND sfa.artist_id IN (")
                .append(placeholders).append(") )");
        params.addAll(featuredArtistIds);
    }

    private void appendAlbumSortOrder(StringBuilder sql, String sortBy, String sortDir,
                                      String sortBy2, String sortDir2,
                                      String sortBy3, String sortDir3,
                                      Integer randomSeed) {
        List<String> clauses = new ArrayList<>();
        List<String> appliedSorts = new ArrayList<>();

        String effectiveSortBy = sortBy != null ? sortBy : "name";
        boolean hasSecondSort = sortBy2 != null && !sortBy2.isBlank();
        boolean hasThirdSort = sortBy3 != null && !sortBy3.isBlank();

        appendAlbumSortClause(clauses, appliedSorts, effectiveSortBy, sortDir, !hasSecondSort, randomSeed);
        appendAlbumSortClause(clauses, appliedSorts, sortBy2, sortDir2, !hasThirdSort, randomSeed);
        appendAlbumSortClause(clauses, appliedSorts, sortBy3, sortDir3, true, randomSeed);

        clauses.add("play_count DESC");
        clauses.add("a.name");
        sql.append(" ORDER BY ").append(String.join(", ", clauses));
    }

    private void appendAlbumSortClause(List<String> clauses, List<String> appliedSorts, String sortBy, String sortDir, boolean allowInternalTieBreakers, Integer randomSeed) {
        if (sortBy == null || sortBy.isBlank() || appliedSorts.contains(sortBy)) {
            return;
        }

        String direction = "desc".equalsIgnoreCase(sortDir) ? "DESC" : "ASC";
        String clause = switch (sortBy) {
            case "artist" -> "ar.name " + direction;
            case "avg_length" -> "CAST(COALESCE(song_stats.album_length, 0) AS REAL) / NULLIF(COALESCE(song_stats.song_count, 0), 0) " + direction + " NULLS LAST";
            case "avg_plays" -> "CAST(COALESCE(play_stats.play_count, 0) AS REAL) / NULLIF(COALESCE(song_stats.song_count, 0), 0) " + direction + " NULLS LAST";
            case "country" -> "ar.country " + direction + " NULLS LAST";
            case "ethnicity" -> "e.name " + direction + " NULLS LAST";
            case "featured_artist_count" -> "COALESCE(album_fac.featured_artist_count, 0) " + direction;
            case "genre" -> "COALESCE(g_override.name, g_artist.name) " + direction + " NULLS LAST";
            case "language" -> "COALESCE(l_override.name, l_artist.name) " + direction + " NULLS LAST";
            case "legacy_plays" -> "COALESCE(play_stats.robertlover_play_count, 0) " + direction;
            case "primary_plays" -> "COALESCE(play_stats.vatito_play_count, 0) " + direction;
            case "release_date" -> "a.release_date " + direction + " NULLS LAST";
            case "solo_songs" -> "COALESCE(album_solo.solo_song_count, 0) " + direction;
            case "song_count" -> "song_count " + direction;
            case "songs_with_features" -> "COALESCE(album_feat.featured_song_count, 0) " + direction;
            case "subgenre" -> "COALESCE(sg_override.name, sg_artist.name) " + direction + " NULLS LAST";
            case "album_length" -> "album_length " + direction;
            case "plays" -> "play_count " + direction;
            case "time" -> "time_listened " + direction;
            case "first_listened" -> "first_listened " + direction + " NULLS LAST";
            case "last_listened" -> "last_listened " + direction + " NULLS LAST";
            case "days_listened" -> "days_listened " + direction;
            case "weeks_listened" -> "weeks_listened " + direction;
            case "months_listened" -> "months_listened " + direction;
            case "years_listened" -> "years_listened " + direction;
            // Consistency: years with plays, ties to the higher share (later first year), then plays
            case "consistency" -> "years_listened " + direction + ", substr(first_listened, 1, 4) " + direction
                    + " NULLS LAST, play_count " + direction;
            case "age_at_release" -> "CAST((julianday(a.release_date) - julianday(ar.birth_date)) / 365.25 AS INTEGER) " + direction + " NULLS LAST";
            case "birth_date" -> "ar.birth_date " + direction + " NULLS LAST";
            case "death_date" -> "ar.death_date " + direction + " NULLS LAST";
            case "image_count" -> "image_count " + direction;
            case "random" -> RandomSortUtils.sqliteNumericExpression("a.id", randomSeed);
                case "seasonal_chart_peak" -> allowInternalTieBreakers
                    ? "seasonal_chart_peak " + direction + " NULLS LAST, seasonal_chart_peak_start_date DESC NULLS LAST"
                    : "seasonal_chart_peak " + direction + " NULLS LAST";
                case "weekly_chart_peak" -> allowInternalTieBreakers
                    ? "weekly_chart_peak " + direction + " NULLS LAST, weekly_chart_peak_start_date DESC NULLS LAST"
                    : "weekly_chart_peak " + direction + " NULLS LAST";
            case "weekly_chart_weeks" -> "weekly_chart_weeks " + direction;
            case "weekly_chart_peak_weeks" -> "weekly_chart_peak_weeks " + direction + " NULLS LAST";
                case "yearly_chart_peak" -> allowInternalTieBreakers
                    ? "yearly_chart_peak " + direction + " NULLS LAST, yearly_chart_peak_period DESC NULLS LAST"
                    : "yearly_chart_peak " + direction + " NULLS LAST";
            case "first_full_listen" -> "lfl.first_full_listen_date " + direction + " NULLS LAST";
            case "last_full_listen" -> "lfl.last_full_listen_date " + direction + " NULLS LAST";
            case "full_album_plays" -> "COALESCE(lfl.full_album_plays, 0) " + direction;
            case "itunes_presence" -> "CAST(COALESCE(itunes_stats.itunes_song_count,0) AS REAL)*100.0/NULLIF(COALESCE(song_stats.song_count,0),0) " + direction + " NULLS LAST";
            default -> "a.name " + direction;
        };

        clauses.add(clause);
        appliedSorts.add(sortBy);
    }
    
    public long countAlbumsWithFilters(String name, List<Integer> artistName, List<Integer> featuredArtistIds,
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
                                       String organized, Integer imageCountMin, Integer imageCountMax, String hasFeaturedArtists, String isBand,
                                       String itunesIdsJson, String inItunes,
                                       Integer ageMin, Integer ageMax, String ageMode,
                                       Integer ageAtReleaseMin, Integer ageAtReleaseMax,
                                       String birthDate, String birthDateFrom, String birthDateTo, String birthDateMode,
                                       String deathDate, String deathDateFrom, String deathDateTo, String deathDateMode,
                                       Integer playCountMin, Integer playCountMax, Integer songCountMin, Integer songCountMax,
                                       Integer lengthMin, Integer lengthMax, String lengthMode,
                                       Integer weeklyChartPeak, String weeklyChartPeakMode, Integer weeklyChartWeeks,
                                       Integer weeklyChartPeakWeeks, String weeklyChartPeakWeeksMode,
                                       String weeklyChartDateFrom, String weeklyChartDateTo, String weeklyChartSeason,
                                       Integer seasonalChartPeak, Integer seasonalChartSeasons,
                                       String seasonalChartDateFrom, String seasonalChartDateTo, String seasonalChartSeason,
                                       Integer yearlyChartPeak, Integer yearlyChartYears,
                                       String yearlyChartDateFrom, String yearlyChartDateTo,
                                       String firstFullListenDate, String firstFullListenDateFrom, String firstFullListenDateTo, String firstFullListenDateMode,
                                       String lastFullListenDate, String lastFullListenDateFrom, String lastFullListenDateTo, String lastFullListenDateMode,
                                       Integer fullAlbumPlaysMin, Integer fullAlbumPlaysMax,
                                       Integer itunesPresenceMin, Integer itunesPresenceMax,
                                       String itunesSongIdsJson) {
        boolean needsFullListen = (firstFullListenDateMode != null && !firstFullListenDateMode.isEmpty())
                || (lastFullListenDateMode != null && !lastFullListenDateMode.isEmpty())
                || fullAlbumPlaysMin != null || fullAlbumPlaysMax != null;
        String fullListenStatsJson = needsFullListen ? buildFullListenStatsJson() : null;
        // Build account filter subquery for play_stats if we need play count filter
        StringBuilder accountFilterClause = new StringBuilder();
        List<Object> accountParams = new ArrayList<>();
        
        // Build listened date filter clause for play_stats subquery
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
        
        boolean needsItunesJoin = (itunesPresenceMin != null || itunesPresenceMax != null);
        StringBuilder sql = new StringBuilder();
        
        // Use a more efficient approach with JOIN for account filtering
        if (accounts != null && !accounts.isEmpty() && "includes".equalsIgnoreCase(accountMode)) {
            sql.append(
                "SELECT COUNT(DISTINCT a.id) " +
                "FROM Album a " +
                "LEFT JOIN Artist ar ON a.artist_id = ar.id ");
            
            // Add play_stats JOIN if we need to filter by play count or listened date
            if (playCountMin != null || playCountMax != null || hasListenedDateFilter) {
                sql.append(hasListenedDateFilter ? "INNER JOIN (" : "LEFT JOIN (");
                sql.append("""
                        SELECT s.album_id, COUNT(*) as play_count
                        FROM Play p
                        JOIN Song s ON p.song_id = s.id
                        WHERE 1=1 """);
                sql.append(accountFilterClause);
                sql.append(listenedDateFilterClause);
                sql.append("""
                        GROUP BY s.album_id
                    ) play_stats ON play_stats.album_id = a.id
                    """);
            }
            
            // Pre-aggregate iTunes stats as JOINs to avoid correlated subqueries per row
            if (needsItunesJoin) {
                sql.append("LEFT JOIN (SELECT album_id, COUNT(*) as itunes_song_count FROM Song WHERE id IN (SELECT value FROM json_each(?)) AND album_id IS NOT NULL GROUP BY album_id) itunes_count_stats ON itunes_count_stats.album_id = a.id ");
                sql.append("LEFT JOIN (SELECT album_id, COUNT(*) as song_count FROM Song WHERE album_id IS NOT NULL GROUP BY album_id) album_song_count_stats ON album_song_count_stats.album_id = a.id ");
            }
            sql.append("INNER JOIN Song s ON s.album_id = a.id " +
                "INNER JOIN Play p ON p.song_id = s.id " +
                "WHERE p.account IN (");
            for (int i = 0; i < accounts.size(); i++) {
                if (i > 0) sql.append(",");
                sql.append("?");
            }
            sql.append(") ");
        } else {
            sql.append(
                "SELECT COUNT(*) " +
                "FROM Album a " +
                "LEFT JOIN Artist ar ON a.artist_id = ar.id ");
            
            // Add song_stats JOIN if we need to filter by length
            if (lengthMin != null || lengthMax != null || (lengthMode != null && !lengthMode.isEmpty())) {
                sql.append("LEFT JOIN (SELECT album_id, COUNT(*) as song_count, SUM(length_seconds) as album_length FROM Song GROUP BY album_id) song_stats ON song_stats.album_id = a.id ");
            }
            
            // Add play_stats JOIN if we need to filter by play count or listened date
            if (playCountMin != null || playCountMax != null || hasListenedDateFilter) {
                sql.append(hasListenedDateFilter ? "INNER JOIN (" : "LEFT JOIN (");
                sql.append("""
                        SELECT s.album_id, COUNT(*) as play_count
                        FROM Play p
                        JOIN Song s ON p.song_id = s.id
                        WHERE 1=1 """);
                sql.append(accountFilterClause);
                sql.append(listenedDateFilterClause);
                sql.append("""
                        GROUP BY s.album_id
                    ) play_stats ON play_stats.album_id = a.id
                    """);
            }
            
            // Pre-aggregate iTunes stats as JOINs to avoid correlated subqueries per row
            if (needsItunesJoin) {
                sql.append("LEFT JOIN (SELECT album_id, COUNT(*) as itunes_song_count FROM Song WHERE id IN (SELECT value FROM json_each(?)) AND album_id IS NOT NULL GROUP BY album_id) itunes_count_stats ON itunes_count_stats.album_id = a.id ");
                sql.append("LEFT JOIN (SELECT album_id, COUNT(*) as song_count FROM Song WHERE album_id IS NOT NULL GROUP BY album_id) album_song_count_stats ON album_song_count_stats.album_id = a.id ");
            }
            sql.append("WHERE 1=1 ");
        }
        

        if (needsFullListen) {
            // Inject CTE prefix and lfl LEFT JOIN into SQL
            String cte = fullListenStatsCte();
            String sqlStr = sql.toString();
            // Insert lfl LEFT JOIN before WHERE/AND 1=1
            String marker = "WHERE 1=1 ";
            int whereIdx = sqlStr.lastIndexOf(marker);
            if (whereIdx < 0) { marker = "AND 1=1 "; whereIdx = sqlStr.lastIndexOf(marker); }
            if (whereIdx >= 0) {
                sqlStr = sqlStr.substring(0, whereIdx) + "LEFT JOIN last_full_listen lfl ON lfl.album_id = a.id " + sqlStr.substring(whereIdx);
            }
            sql = new StringBuilder(cte + sqlStr);
        }
        List<Object> params = new ArrayList<>();
        if (needsFullListen) {
            params.add(fullListenStatsJson);
        }
        
        // Add account params for play_stats subquery
        if (playCountMin != null || playCountMax != null || hasListenedDateFilter) {
            params.addAll(accountParams);
            params.addAll(listenedDateParams);
        }
        
        // iTunes JOIN param (appears in FROM clause after play_stats, before main WHERE conditions)
        if (needsItunesJoin) {
            params.add(itunesSongIdsJson != null ? itunesSongIdsJson : "[]");
        }
        
        // Account params for main query if using includes mode
        if (accounts != null && !accounts.isEmpty() && "includes".equalsIgnoreCase(accountMode)) {
            params.addAll(accounts);
        }
        
        // Name filters with accent-insensitive search
        if (name != null && !name.trim().isEmpty()) {
            sql.append(" AND ").append(library.util.StringNormalizer.sqlNormalizeColumn("a.name")).append(" LIKE ?");
            params.add("%" + library.util.StringNormalizer.normalizeForSearch(name) + "%");
        }
        
        ArtistFilterMode.appendSqlFilter(sql, params, "ar.id", artistName);

        appendFeaturedArtistFilter(sql, params, featuredArtistIds);
        
        if (genreMode != null) {
            String placeholders = genreIds != null ? String.join(",", genreIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(genreMode)) {
                sql.append(" AND ((a.override_genre_id IS NULL) AND (ar.genre_id IS NULL))");
            } else if ("isnotnull".equals(genreMode)) {
                sql.append(" AND (a.override_genre_id IS NOT NULL OR ar.genre_id IS NOT NULL)");
            } else if (genreIds != null && !genreIds.isEmpty()) {
                if ("includes".equals(genreMode)) {
                    sql.append(" AND ((a.override_genre_id IN (").append(placeholders).append(") ) OR (a.override_genre_id IS NULL AND ar.genre_id IN (").append(placeholders).append(") ))");
                    params.addAll(genreIds);
                    params.addAll(genreIds);
                } else if ("excludes".equals(genreMode)) {
                    sql.append(" AND (COALESCE(a.override_genre_id, ar.genre_id) NOT IN (").append(placeholders).append(") OR COALESCE(a.override_genre_id, ar.genre_id) IS NULL)");
                    params.addAll(genreIds);
                }
            }
        }
        
        if (subgenreMode != null) {
            String placeholders = subgenreIds != null ? String.join(",", subgenreIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(subgenreMode)) {
                sql.append(" AND ((a.override_subgenre_id IS NULL) AND (ar.subgenre_id IS NULL))");
            } else if ("isnotnull".equals(subgenreMode)) {
                sql.append(" AND (a.override_subgenre_id IS NOT NULL OR ar.subgenre_id IS NOT NULL)");
            } else if (subgenreIds != null && !subgenreIds.isEmpty()) {
                if ("includes".equals(subgenreMode)) {
                    sql.append(" AND ((a.override_subgenre_id IN (").append(placeholders).append(") ) OR (a.override_subgenre_id IS NULL AND ar.subgenre_id IN (").append(placeholders).append(") ))");
                    params.addAll(subgenreIds);
                    params.addAll(subgenreIds);
                } else if ("excludes".equals(subgenreMode)) {
                    sql.append(" AND (COALESCE(a.override_subgenre_id, ar.subgenre_id) NOT IN (").append(placeholders).append(") OR COALESCE(a.override_subgenre_id, ar.subgenre_id) IS NULL)");
                    params.addAll(subgenreIds);
                }
            }
        }
        
        if (languageMode != null) {
            String placeholders = languageIds != null ? String.join(",", languageIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(languageMode)) {
                sql.append(" AND ((a.override_language_id IS NULL) AND (ar.language_id IS NULL))");
            } else if ("isnotnull".equals(languageMode)) {
                sql.append(" AND (a.override_language_id IS NOT NULL OR ar.language_id IS NOT NULL)");
            } else if (languageIds != null && !languageIds.isEmpty()) {
                if ("includes".equals(languageMode)) {
                    sql.append(" AND ((a.override_language_id IN (").append(placeholders).append(") ) OR (a.override_language_id IS NULL AND ar.language_id IN (").append(placeholders).append(") ))");
                    params.addAll(languageIds);
                    params.addAll(languageIds);
                } else if ("excludes".equals(languageMode)) {
                    sql.append(" AND (COALESCE(a.override_language_id, ar.language_id) NOT IN (").append(placeholders).append(") OR COALESCE(a.override_language_id, ar.language_id) IS NULL)");
                    params.addAll(languageIds);
                }
            }
        }
        
        if (genderMode != null) {
            String placeholders = genderIds != null ? String.join(",", genderIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(genderMode)) {
                sql.append(" AND ar.gender_id IS NULL");
            } else if ("isnotnull".equals(genderMode)) {
                sql.append(" AND ar.gender_id IS NOT NULL");
            } else if (genderIds != null && !genderIds.isEmpty()) {
                if ("includes".equals(genderMode)) {
                    sql.append(" AND ar.gender_id IN (").append(placeholders).append(")");
                    params.addAll(genderIds);
                } else if ("excludes".equals(genderMode)) {
                    sql.append(" AND (ar.gender_id NOT IN (").append(placeholders).append(") OR ar.gender_id IS NULL)");
                    params.addAll(genderIds);
                }
            }
        }
        
        if (ethnicityMode != null) {
            String placeholders = ethnicityIds != null ? String.join(",", ethnicityIds.stream().map(id -> "?").toList()) : null;
            if ("isnull".equals(ethnicityMode)) {
                sql.append(" AND ar.ethnicity_id IS NULL");
            } else if ("isnotnull".equals(ethnicityMode)) {
                sql.append(" AND ar.ethnicity_id IS NOT NULL");
            } else if (ethnicityIds != null && !ethnicityIds.isEmpty()) {
                if ("includes".equals(ethnicityMode)) {
                    sql.append(" AND ar.ethnicity_id IN (").append(placeholders).append(")");
                    params.addAll(ethnicityIds);
                } else if ("excludes".equals(ethnicityMode)) {
                    sql.append(" AND (ar.ethnicity_id NOT IN (").append(placeholders).append(") OR ar.ethnicity_id IS NULL)");
                    params.addAll(ethnicityIds);
                }
            }
        }
        
        if (countryMode != null) {
            String placeholders = countries != null ? String.join(",", countries.stream().map(c -> "?").toList()) : null;
            if ("isnull".equals(countryMode)) {
                sql.append(" AND ar.country IS NULL");
            } else if ("isnotnull".equals(countryMode)) {
                sql.append(" AND ar.country IS NOT NULL");
            } else if (countries != null && !countries.isEmpty()) {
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
        SqlFilterHelper.appendTagFilter(sql, params, "a.id", "AlbumTag", "album_id", tagIds, tagMode);
        
        // Release Date filter
        if (releaseDateMode != null && !releaseDateMode.isEmpty()) {
            switch (releaseDateMode) {
                case "isnull":
                    sql.append(" AND a.release_date IS NULL");
                    break;
                case "isnotnull":
                    sql.append(" AND a.release_date IS NOT NULL");
                    break;
                case "exact":
                    if (releaseDate != null && !releaseDate.isEmpty()) {
                        sql.append(" AND DATE(a.release_date) = ?");
                        params.add(releaseDate);
                    }
                    break;
                case "gte":
                    if (releaseDate != null && !releaseDate.isEmpty()) {
                        sql.append(" AND DATE(a.release_date) >= ?");
                        params.add(releaseDate);
                    }
                    break;
                case "lte":
                    if (releaseDate != null && !releaseDate.isEmpty()) {
                        sql.append(" AND DATE(a.release_date) <= ?");
                        params.add(releaseDate);
                    }
                    break;
                case "between":
                    if (releaseDateFrom != null && !releaseDateFrom.isEmpty()) {
                        sql.append(" AND DATE(a.release_date) >= ?");
                        params.add(releaseDateFrom);
                    }
                    if (releaseDateTo != null && !releaseDateTo.isEmpty()) {
                        sql.append(" AND DATE(a.release_date) <= ?");
                        params.add(releaseDateTo);
                    }
                    break;
            }
        }
        
        // First Listened Date filter
        if (firstListenedDateMode != null && !firstListenedDateMode.isEmpty()) {
            String subquery = "(SELECT MIN(p.play_date) FROM Play p WHERE p.song_id IN (SELECT id FROM Song WHERE album_id = a.id))";
            switch (firstListenedDateMode) {
                case "exact":
                    if (firstListenedDate != null && !firstListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") = ?");
                        params.add(firstListenedDate);
                    }
                    break;
                case "gte":
                    if (firstListenedDate != null && !firstListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") >= ?");
                        params.add(firstListenedDate);
                    }
                    break;
                case "lte":
                    if (firstListenedDate != null && !firstListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") <= ?");
                        params.add(firstListenedDate);
                    }
                    break;
                case "between":
                    if (firstListenedDateFrom != null && !firstListenedDateFrom.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") >= ?");
                        params.add(firstListenedDateFrom);
                    }
                    if (firstListenedDateTo != null && !firstListenedDateTo.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") <= ?");
                        params.add(firstListenedDateTo);
                    }
                    break;
            }
        }
        
        // Last Listened Date filter
        if (lastListenedDateMode != null && !lastListenedDateMode.isEmpty()) {
            String subquery = "(SELECT MAX(p.play_date) FROM Play p WHERE p.song_id IN (SELECT id FROM Song WHERE album_id = a.id))";
            switch (lastListenedDateMode) {
                case "exact":
                    if (lastListenedDate != null && !lastListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") = ?");
                        params.add(lastListenedDate);
                    }
                    break;
                case "gte":
                    if (lastListenedDate != null && !lastListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") >= ?");
                        params.add(lastListenedDate);
                    }
                    break;
                case "lte":
                    if (lastListenedDate != null && !lastListenedDate.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") <= ?");
                        params.add(lastListenedDate);
                    }
                    break;
                case "between":
                    if (lastListenedDateFrom != null && !lastListenedDateFrom.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") >= ?");
                        params.add(lastListenedDateFrom);
                    }
                    if (lastListenedDateTo != null && !lastListenedDateTo.isEmpty()) {
                        sql.append(" AND DATE(").append(subquery).append(") <= ?");
                        params.add(lastListenedDateTo);
                    }
                    break;
            }
        }
        

        appendFullListenDateFilter(sql, params, "first_full_listen_date",
                firstFullListenDate, firstFullListenDateFrom, firstFullListenDateTo, firstFullListenDateMode);

        // Last Full Listen Date filter
        if (lastFullListenDateMode != null && !lastFullListenDateMode.isEmpty()) {
            switch (lastFullListenDateMode) {
                case "isnull":
                    sql.append(" AND lfl.last_full_listen_date IS NULL");
                    break;
                case "isnotnull":
                    sql.append(" AND lfl.last_full_listen_date IS NOT NULL");
                    break;
                case "exact":
                    if (lastFullListenDate != null && !lastFullListenDate.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) = ?");
                        params.add(lastFullListenDate);
                    }
                    break;
                case "gte":
                    if (lastFullListenDate != null && !lastFullListenDate.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) >= ?");
                        params.add(lastFullListenDate);
                    }
                    break;
                case "lte":
                    if (lastFullListenDate != null && !lastFullListenDate.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) <= ?");
                        params.add(lastFullListenDate);
                    }
                    break;
                case "between":
                    if (lastFullListenDateFrom != null && !lastFullListenDateFrom.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) >= ?");
                        params.add(lastFullListenDateFrom);
                    }
                    if (lastFullListenDateTo != null && !lastFullListenDateTo.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) <= ?");
                        params.add(lastFullListenDateTo);
                    }
                    break;
            }
        }
        appendFullAlbumPlaysFilter(sql, params, fullAlbumPlaysMin, fullAlbumPlaysMax);

        // Organized filter
        if (organized != null && !organized.isEmpty()) {
            if ("true".equalsIgnoreCase(organized)) {
                sql.append(" AND a.organized = 1 ");
            } else if ("false".equalsIgnoreCase(organized)) {
                sql.append(" AND (a.organized = 0 OR a.organized IS NULL) ");
            }
        }
        
        // Image Count filter (counts primary image + gallery images)
        if (imageCountMin != null) {
            sql.append(" AND ((CASE WHEN a.image IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM AlbumImage WHERE album_id = a.id)) >= ? ");
            params.add(imageCountMin);
        }
        if (imageCountMax != null) {
            sql.append(" AND ((CASE WHEN a.image IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM AlbumImage WHERE album_id = a.id)) <= ? ");
            params.add(imageCountMax);
        }
        
        // Has Featured Artists filter (check if any song in the album has featured artists)
        if (hasFeaturedArtists != null && !hasFeaturedArtists.isEmpty()) {
            if ("true".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND EXISTS (SELECT 1 FROM SongFeaturedArtist sfa JOIN Song s ON sfa.song_id = s.id WHERE s.album_id = a.id) ");
            } else if ("false".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND NOT EXISTS (SELECT 1 FROM SongFeaturedArtist sfa JOIN Song s ON sfa.song_id = s.id WHERE s.album_id = a.id) ");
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
        SqlFilterHelper.appendItunesIdFilter(sql, params, "a.id", itunesIdsJson, inItunes);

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

        // Age at Release filter (artist's age when album was released)
        if (ageAtReleaseMin != null || ageAtReleaseMax != null) {
            String ageAtReleaseExpr = "CAST((julianday(a.release_date) - julianday(ar.birth_date)) / 365.25 AS INTEGER)";
            if (ageAtReleaseMin != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND a.release_date IS NOT NULL AND ").append(ageAtReleaseExpr).append(" >= ? ");
                params.add(ageAtReleaseMin);
            }
            if (ageAtReleaseMax != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND a.release_date IS NOT NULL AND ").append(ageAtReleaseExpr).append(" <= ? ");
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
        
        // Song count filter
        if (songCountMin != null) {
            sql.append(" AND (SELECT COUNT(*) FROM Song WHERE album_id = a.id) >= ? ");
            params.add(songCountMin);
        }
        if (songCountMax != null) {
            sql.append(" AND (SELECT COUNT(*) FROM Song WHERE album_id = a.id) <= ? ");
            params.add(songCountMax);
        }
        
        // Length filter (album_length in seconds)
        if (lengthMode != null && !lengthMode.isEmpty()) {
            if ("null".equalsIgnoreCase(lengthMode) || "zero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND (COALESCE(song_stats.album_length, 0) = 0) ");
            } else if ("notnull".equalsIgnoreCase(lengthMode) || "nonzero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND (COALESCE(song_stats.album_length, 0) > 0) ");
            } else if ("lt".equalsIgnoreCase(lengthMode) && lengthMax != null) {
                sql.append(" AND COALESCE(song_stats.album_length, 0) < ? ");
                params.add(lengthMax);
            } else if ("gt".equalsIgnoreCase(lengthMode) && lengthMin != null) {
                sql.append(" AND COALESCE(song_stats.album_length, 0) > ? ");
                params.add(lengthMin);
            } else {
                // Default "range" mode
                if (lengthMin != null) {
                    sql.append(" AND COALESCE(song_stats.album_length, 0) >= ? ");
                    params.add(lengthMin);
                }
                if (lengthMax != null) {
                    sql.append(" AND COALESCE(song_stats.album_length, 0) <= ? ");
                    params.add(lengthMax);
                }
            }
        }
        
        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.album_id", "a.id", "album", "weekly", "weeks",
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartDateFrom, weeklyChartDateTo, weeklyChartSeason,
                weeklyChartPeakWeeks, weeklyChartPeakWeeksMode);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.album_id", "a.id", "album", "seasonal", "seasons",
                seasonalChartPeak, seasonalChartSeasons, seasonalChartDateFrom, seasonalChartDateTo, seasonalChartSeason);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.album_id", "a.id", "album", "yearly", "years",
                yearlyChartPeak, yearlyChartYears, yearlyChartDateFrom, yearlyChartDateTo, null);
        
        // iTunes presence ratio filter (using pre-joined itunes_count_stats)
        if (itunesPresenceMin != null) {
            sql.append(" AND CAST(COALESCE(itunes_count_stats.itunes_song_count, 0) AS REAL) * 100.0 / NULLIF(COALESCE(album_song_count_stats.song_count, 0), 0) >= ? ");
            params.add(itunesPresenceMin);
        }
        if (itunesPresenceMax != null) {
            sql.append(" AND CAST(COALESCE(itunes_count_stats.itunes_song_count, 0) AS REAL) * 100.0 / NULLIF(COALESCE(album_song_count_stats.song_count, 0), 0) <= ? ");
            params.add(itunesPresenceMax);
        }
        
        Long count = jdbcTemplate.queryForObject(sql.toString(), Long.class, params.toArray());
        return count != null ? count : 0;
    }
    
    /**
     * Count the filtered albums per effective gender, genre, ethnicity, language and country (album overrides
     * first, then the artist) in one GROUP BY, for the list page's breakdown tiles.
     */
    public CatalogBreakdownCounts countAlbumBreakdownsWithFilters(String name, List<Integer> artistName, List<Integer> featuredArtistIds,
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
                                       String organized, Integer imageCountMin, Integer imageCountMax, String hasFeaturedArtists, String isBand,
                                       Integer ageMin, Integer ageMax, String ageMode,
                                       Integer ageAtReleaseMin, Integer ageAtReleaseMax,
                                       String birthDate, String birthDateFrom, String birthDateTo, String birthDateMode,
                                       String deathDate, String deathDateFrom, String deathDateTo, String deathDateMode,
                                       String itunesIdsJson, String inItunes,
                                       Integer playCountMin, Integer playCountMax, Integer songCountMin, Integer songCountMax,
                                       Integer lengthMin, Integer lengthMax, String lengthMode,
                                       Integer weeklyChartPeak, String weeklyChartPeakMode, Integer weeklyChartWeeks,
                                               Integer weeklyChartPeakWeeks, String weeklyChartPeakWeeksMode,
                                               String weeklyChartDateFrom, String weeklyChartDateTo, String weeklyChartSeason,
                                               Integer seasonalChartPeak, Integer seasonalChartSeasons,
                                               String seasonalChartDateFrom, String seasonalChartDateTo, String seasonalChartSeason,
                                       Integer yearlyChartPeak, Integer yearlyChartYears,
                                       String yearlyChartDateFrom, String yearlyChartDateTo,
                                       String firstFullListenDate, String firstFullListenDateFrom, String firstFullListenDateTo, String firstFullListenDateMode,
                                       String lastFullListenDate, String lastFullListenDateFrom, String lastFullListenDateTo, String lastFullListenDateMode,
                                       Integer fullAlbumPlaysMin, Integer fullAlbumPlaysMax,
                                       Integer itunesPresenceMin, Integer itunesPresenceMax,
                                       String itunesSongIdsJson) {
        boolean needsFullListen = (firstFullListenDateMode != null && !firstFullListenDateMode.isEmpty())
                || (lastFullListenDateMode != null && !lastFullListenDateMode.isEmpty())
                || fullAlbumPlaysMin != null || fullAlbumPlaysMax != null;
        String fullListenStatsJson = needsFullListen ? buildFullListenStatsJson() : null;
        // Build account filter subquery for play_stats if we need play count filter
        StringBuilder accountFilterClause = new StringBuilder();
        List<Object> accountParams = new ArrayList<>();
        
        // Build listened date filter clause for play_stats subquery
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
        
        boolean needsItunesJoinGender = (itunesPresenceMin != null || itunesPresenceMax != null);
        StringBuilder sql = new StringBuilder();
        
        sql.append(
            "SELECT ar.gender_id AS bd_gender, COALESCE(a.override_genre_id, ar.genre_id) AS bd_genre, " +
            "ar.ethnicity_id AS bd_ethnicity, COALESCE(a.override_language_id, ar.language_id) AS bd_language, " +
            "ar.country AS bd_country, COUNT(DISTINCT a.id) as cnt " +
            "FROM Album a " +
            "LEFT JOIN Artist ar ON a.artist_id = ar.id ");

        if (lengthMin != null || lengthMax != null || (lengthMode != null && !lengthMode.isEmpty())) {
            sql.append("LEFT JOIN (SELECT album_id, COUNT(*) as song_count, SUM(length_seconds) as album_length FROM Song GROUP BY album_id) song_stats ON song_stats.album_id = a.id ");
        }

        if (playCountMin != null || playCountMax != null || hasListenedDateFilter) {
            sql.append(hasListenedDateFilter ? "INNER JOIN (" : "LEFT JOIN (");
            sql.append("""
                    SELECT s.album_id, COUNT(*) as play_count
                    FROM Play p
                    JOIN Song s ON p.song_id = s.id
                    WHERE 1=1 """);
            sql.append(accountFilterClause);
            sql.append(listenedDateFilterClause);
            sql.append("""
                    GROUP BY s.album_id
                ) play_stats ON play_stats.album_id = a.id
                """);
        }

        if (needsItunesJoinGender) {
            sql.append("LEFT JOIN (SELECT album_id, COUNT(*) as itunes_song_count FROM Song WHERE id IN (SELECT value FROM json_each(?)) AND album_id IS NOT NULL GROUP BY album_id) itunes_count_stats ON itunes_count_stats.album_id = a.id ");
            sql.append("LEFT JOIN (SELECT album_id, COUNT(*) as song_count FROM Song WHERE album_id IS NOT NULL GROUP BY album_id) album_song_count_stats ON album_song_count_stats.album_id = a.id ");
        }
        sql.append("WHERE 1=1 ");

        if (needsFullListen) {
            String cte = fullListenStatsCte();
            String sqlStr = sql.toString();
            String marker = "WHERE 1=1 ";
            int whereIdx = sqlStr.lastIndexOf(marker);
            if (whereIdx >= 0) {
                sqlStr = sqlStr.substring(0, whereIdx) + "LEFT JOIN last_full_listen lfl ON lfl.album_id = a.id " + sqlStr.substring(whereIdx);
            }
            sql = new StringBuilder(cte + sqlStr);
        }
        
        List<Object> params = new ArrayList<>();
        if (needsFullListen) {
            params.add(fullListenStatsJson);
        }
        
        // Add account params for play_stats subquery
        if (playCountMin != null || playCountMax != null || hasListenedDateFilter) {
            params.addAll(accountParams);
            params.addAll(listenedDateParams);
        }
        
        // iTunes JOIN param (appears in FROM clause before WHERE conditions)
        if (needsItunesJoinGender) {
            params.add(itunesSongIdsJson != null ? itunesSongIdsJson : "[]");
        }
        
        // Account params for main query if using includes mode
        if (accounts != null && !accounts.isEmpty() && "includes".equalsIgnoreCase(accountMode)) {
            params.addAll(accounts);
        }

        if (accounts != null && !accounts.isEmpty()) {
            if ("includes".equalsIgnoreCase(accountMode)) {
                sql.append(" AND EXISTS (SELECT 1 FROM Play p JOIN Song song ON p.song_id = song.id WHERE song.album_id = a.id AND p.account IN (");
                for (int i = 0; i < accounts.size(); i++) {
                    if (i > 0) sql.append(",");
                    sql.append("?");
                }
                sql.append("))");
            }
        }
        
        // Name filters with accent-insensitive search
        if (name != null && !name.trim().isEmpty()) {
            sql.append(" AND ").append(library.util.StringNormalizer.sqlNormalizeColumn("a.name")).append(" LIKE ?");
            params.add("%" + library.util.StringNormalizer.normalizeForSearch(name) + "%");
        }
        
        ArtistFilterMode.appendSqlFilter(sql, params, "ar.id", artistName);

        appendFeaturedArtistFilter(sql, params, featuredArtistIds);
        
        // Gender filter (filter on artist gender)
        library.util.SqlFilterHelper.appendIdFilter(sql, params, "ar.gender_id", genderIds, genderMode);
        
        // Genre filter (using COALESCE to check album override first, then artist)
        String genreExpr = "COALESCE(a.override_genre_id, ar.genre_id)";
        library.util.SqlFilterHelper.appendIdFilter(sql, params, genreExpr, genreIds, genreMode);
        
        // Subgenre filter
        String subgenreExpr = "COALESCE(a.override_subgenre_id, ar.subgenre_id)";
        library.util.SqlFilterHelper.appendIdFilter(sql, params, subgenreExpr, subgenreIds, subgenreMode);
        
        // Language filter
        String languageExpr = "COALESCE(a.override_language_id, ar.language_id)";
        library.util.SqlFilterHelper.appendIdFilter(sql, params, languageExpr, languageIds, languageMode);
        
        // Ethnicity filter
        library.util.SqlFilterHelper.appendIdFilter(sql, params, "ar.ethnicity_id", ethnicityIds, ethnicityMode);
        
        // Country filter
        library.util.SqlFilterHelper.appendStringFilter(sql, params, "ar.country", countries, countryMode);

        // Tag filter
        library.util.SqlFilterHelper.appendTagFilter(sql, params, "a.id", "AlbumTag", "album_id", tagIds, tagMode);
        
        // Release date filter
        library.util.SqlFilterHelper.appendDateFilter(sql, params, "a.release_date", releaseDate, releaseDateFrom, releaseDateTo, releaseDateMode);
        
        // First listened date filter
        String firstListenedSubquery = "(SELECT MIN(p.play_date) FROM Play p WHERE p.song_id IN (SELECT id FROM Song WHERE album_id = a.id))";
        library.util.SqlFilterHelper.appendDateFilter(sql, params, firstListenedSubquery, firstListenedDate, firstListenedDateFrom, firstListenedDateTo, firstListenedDateMode);
        
        // Last listened date filter
        String lastListenedSubquery = "(SELECT MAX(p.play_date) FROM Play p WHERE p.song_id IN (SELECT id FROM Song WHERE album_id = a.id))";
        library.util.SqlFilterHelper.appendDateFilter(sql, params, lastListenedSubquery, lastListenedDate, lastListenedDateFrom, lastListenedDateTo, lastListenedDateMode);
        
        // Birth date filter
        library.util.SqlFilterHelper.appendDateFilter(sql, params, "ar.birth_date", birthDate, birthDateFrom, birthDateTo, birthDateMode);
        
        // Death date filter
        library.util.SqlFilterHelper.appendDateFilter(sql, params, "ar.death_date", deathDate, deathDateFrom, deathDateTo, deathDateMode);
        
        // Age filter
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
        
        // Age at release filter
        if (ageAtReleaseMin != null || ageAtReleaseMax != null) {
            String ageAtReleaseExpr = "CAST((julianday(a.release_date) - julianday(ar.birth_date)) / 365.25 AS INTEGER)";
            if (ageAtReleaseMin != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND a.release_date IS NOT NULL AND ").append(ageAtReleaseExpr).append(" >= ?");
                params.add(ageAtReleaseMin);
            }
            if (ageAtReleaseMax != null) {
                sql.append(" AND ar.birth_date IS NOT NULL AND a.release_date IS NOT NULL AND ").append(ageAtReleaseExpr).append(" <= ?");
                params.add(ageAtReleaseMax);
            }
        }
        
        appendFullAlbumPlaysFilter(sql, params, fullAlbumPlaysMin, fullAlbumPlaysMax);

        // Organized filter
        if (organized != null && !organized.isEmpty()) {
            if ("true".equalsIgnoreCase(organized)) {
                sql.append(" AND a.organized = 1");
            } else if ("false".equalsIgnoreCase(organized)) {
                sql.append(" AND (a.organized = 0 OR a.organized IS NULL)");
            }
        }
        
        // Image count filter
        if (imageCountMin != null) {
            sql.append(" AND ((CASE WHEN a.image IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM AlbumImage WHERE album_id = a.id)) >= ?");
            params.add(imageCountMin);
        }
        if (imageCountMax != null) {
            sql.append(" AND ((CASE WHEN a.image IS NOT NULL THEN 1 ELSE 0 END) + (SELECT COUNT(*) FROM AlbumImage WHERE album_id = a.id)) <= ?");
            params.add(imageCountMax);
        }
        
        // Has featured artists filter
        if (hasFeaturedArtists != null && !hasFeaturedArtists.isEmpty()) {
            if ("true".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND EXISTS (SELECT 1 FROM SongFeaturedArtist sfa JOIN Song s ON sfa.song_id = s.id WHERE s.album_id = a.id)");
            } else if ("false".equalsIgnoreCase(hasFeaturedArtists)) {
                sql.append(" AND NOT EXISTS (SELECT 1 FROM SongFeaturedArtist sfa JOIN Song s ON sfa.song_id = s.id WHERE s.album_id = a.id)");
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
        
        // iTunes filter (pre-computed ID set via json_each)
        SqlFilterHelper.appendItunesIdFilter(sql, params, "a.id", itunesIdsJson, inItunes);
        
        // Play count filter
        if (playCountMin != null) {
            sql.append(" AND COALESCE(play_stats.play_count, 0) >= ?");
            params.add(playCountMin);
        }
        if (playCountMax != null) {
            sql.append(" AND COALESCE(play_stats.play_count, 0) <= ?");
            params.add(playCountMax);
        }
        
        // Song count filter
        if (songCountMin != null) {
            sql.append(" AND (SELECT COUNT(*) FROM Song WHERE album_id = a.id) >= ?");
            params.add(songCountMin);
        }
        if (songCountMax != null) {
            sql.append(" AND (SELECT COUNT(*) FROM Song WHERE album_id = a.id) <= ?");
            params.add(songCountMax);
        }
        
        // Length filter
        if (lengthMin != null || lengthMax != null || (lengthMode != null && !lengthMode.isEmpty())) {
            String lengthExpr = "COALESCE(song_stats.album_length, 0)";
            if ("isnull".equalsIgnoreCase(lengthMode) || "null".equalsIgnoreCase(lengthMode) || "zero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND ").append(lengthExpr).append(" = 0");
            } else if ("isnotnull".equalsIgnoreCase(lengthMode) || "notnull".equalsIgnoreCase(lengthMode) || "nonzero".equalsIgnoreCase(lengthMode)) {
                sql.append(" AND ").append(lengthExpr).append(" > 0");
            } else {
                if (lengthMin != null) {
                    sql.append(" AND ").append(lengthExpr).append(" >= ?");
                    params.add(lengthMin);
                }
                if (lengthMax != null) {
                    sql.append(" AND ").append(lengthExpr).append(" <= ?");
                    params.add(lengthMax);
                }
            }
        }

        appendFullListenDateFilter(sql, params, "first_full_listen_date",
                firstFullListenDate, firstFullListenDateFrom, firstFullListenDateTo, firstFullListenDateMode);

        if (lastFullListenDateMode != null && !lastFullListenDateMode.isEmpty()) {
            switch (lastFullListenDateMode) {
                case "isnull" -> sql.append(" AND lfl.last_full_listen_date IS NULL");
                case "isnotnull" -> sql.append(" AND lfl.last_full_listen_date IS NOT NULL");
                case "exact" -> {
                    if (lastFullListenDate != null && !lastFullListenDate.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) = ?");
                        params.add(lastFullListenDate);
                    }
                }
                case "gte" -> {
                    if (lastFullListenDate != null && !lastFullListenDate.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) >= ?");
                        params.add(lastFullListenDate);
                    }
                }
                case "lte" -> {
                    if (lastFullListenDate != null && !lastFullListenDate.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) <= ?");
                        params.add(lastFullListenDate);
                    }
                }
                case "between" -> {
                    if (lastFullListenDateFrom != null && !lastFullListenDateFrom.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) >= ?");
                        params.add(lastFullListenDateFrom);
                    }
                    if (lastFullListenDateTo != null && !lastFullListenDateTo.isEmpty()) {
                        sql.append(" AND DATE(lfl.last_full_listen_date) <= ?");
                        params.add(lastFullListenDateTo);
                    }
                }
            }
        }
        
        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.album_id", "a.id", "album", "weekly", "weeks",
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartDateFrom, weeklyChartDateTo, weeklyChartSeason,
                weeklyChartPeakWeeks, weeklyChartPeakWeeksMode);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.album_id", "a.id", "album", "seasonal", "seasons",
                seasonalChartPeak, seasonalChartSeasons, seasonalChartDateFrom, seasonalChartDateTo, seasonalChartSeason);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.album_id", "a.id", "album", "yearly", "years",
                yearlyChartPeak, yearlyChartYears, yearlyChartDateFrom, yearlyChartDateTo, null);
        
        // iTunes presence ratio filter (using pre-joined itunes_count_stats)
        if (itunesPresenceMin != null) {
            sql.append(" AND CAST(COALESCE(itunes_count_stats.itunes_song_count, 0) AS REAL) * 100.0 / NULLIF(COALESCE(album_song_count_stats.song_count, 0), 0) >= ? ");
            params.add(itunesPresenceMin);
        }
        if (itunesPresenceMax != null) {
            sql.append(" AND CAST(COALESCE(itunes_count_stats.itunes_song_count, 0) AS REAL) * 100.0 / NULLIF(COALESCE(album_song_count_stats.song_count, 0), 0) <= ? ");
            params.add(itunesPresenceMax);
        }
        
        sql.append(" GROUP BY ar.gender_id, COALESCE(a.override_genre_id, ar.genre_id), ar.ethnicity_id, ")
           .append("COALESCE(a.override_language_id, ar.language_id), ar.country");
        return BreakdownRows.collect(jdbcTemplate, sql.toString(), params);
    }

    /** Song names behind the album's first and last play. */
    public library.dto.ListenedSongs findFirstAndLastListenedSongs(int albumId) {
        String base = "SELECT s.name FROM Play p JOIN Song s ON s.id = p.song_id WHERE s.album_id = ? ORDER BY p.play_date ";
        List<String> first = jdbcTemplate.queryForList(base + "ASC, p.id ASC LIMIT 1", String.class, albumId);
        List<String> last = jdbcTemplate.queryForList(base + "DESC, p.id DESC LIMIT 1", String.class, albumId);
        return new library.dto.ListenedSongs(first.isEmpty() ? null : first.getFirst(), last.isEmpty() ? null : last.getFirst());
    }

    public AlbumFullListenStats findFullListenStatsForAlbum(int albumId) {
        return fullListenCalculator.calculateForAlbum(albumId);
    }

    public Map<Integer, AlbumFullListenStats> findFullListenStatsForAlbums(List<Integer> albumIds) {
        return fullListenCalculator.calculateForAlbums(albumIds);
    }

    private boolean requiresExtendedStatsForSort(String... sortFields) {
        if (sortFields == null) return false;
        for (String sortField : sortFields) {
            if (sortField == null) continue;
            if (sortField.equals("days_listened") || sortField.equals("weeks_listened")
                    || sortField.equals("months_listened") || sortField.equals("years_listened")
                    || sortField.equals("consistency") || sortField.equals("seasonal_chart_peak") || sortField.equals("weekly_chart_peak")
                    || sortField.equals("weekly_chart_weeks") || sortField.equals("weekly_chart_peak_weeks")
                    || sortField.equals("yearly_chart_peak")) {
                return true;
            }
        }
        return false;
    }

    private boolean usesAlbumSort(String sortBy, String sortBy2, String sortBy3, String... candidates) {
        for (String sortField : new String[]{sortBy, sortBy2, sortBy3}) {
            if (sortField == null) continue;
            for (String candidate : candidates) {
                if (candidate.equals(sortField)) return true;
            }
        }
        return false;
    }

    private String albumCatalogBreakdownColumns(boolean includeExtendedStats) {
        if (!includeExtendedStats) {
            return "0 as featured_artist_count, 0 as solo_song_count, 0 as songs_with_feat_count,";
        }
        return "COALESCE(album_fac.featured_artist_count, 0) as featured_artist_count, "
                + "COALESCE(album_solo.solo_song_count, 0) as solo_song_count, "
                + "COALESCE(album_feat.featured_song_count, 0) as songs_with_feat_count,";
    }

    private String albumChartStatsColumns(boolean includeExtendedStats) {
        if (!includeExtendedStats) {
            return "NULL as seasonal_chart_peak, NULL as weekly_chart_peak, 0 as weekly_chart_weeks, "
                    + "NULL as yearly_chart_peak, NULL as weekly_chart_peak_start_date, "
                    + "NULL as seasonal_chart_peak_start_date, NULL as seasonal_chart_peak_period, "
                    + "NULL as yearly_chart_peak_period, 0 as weekly_chart_peak_weeks, "
                    + "0 as seasonal_chart_peak_seasons, 0 as yearly_chart_peak_years,";
        }
        return """
                (SELECT MIN(ce.position) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.album_id = a.id AND c.chart_type = 'album' AND c.period_type = 'seasonal') as seasonal_chart_peak,
                (SELECT MIN(ce.position) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.album_id = a.id AND c.chart_type = 'album' AND c.period_type = 'weekly') as weekly_chart_peak,
                (SELECT COUNT(DISTINCT c.id) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.album_id = a.id AND c.chart_type = 'album' AND c.period_type = 'weekly') as weekly_chart_weeks,
                (SELECT MIN(ce.position) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.album_id = a.id AND c.chart_type = 'album' AND c.period_type = 'yearly') as yearly_chart_peak,
                (SELECT c.period_start_date FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.album_id = a.id AND c.chart_type = 'album' AND c.period_type = 'weekly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.album_id = a.id AND c2.chart_type = 'album' AND c2.period_type = 'weekly') ORDER BY c.period_start_date ASC LIMIT 1) as weekly_chart_peak_start_date,
                (SELECT c.period_start_date FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.album_id = a.id AND c.chart_type = 'album' AND c.period_type = 'seasonal' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.album_id = a.id AND c2.chart_type = 'album' AND c2.period_type = 'seasonal') ORDER BY c.period_start_date ASC LIMIT 1) as seasonal_chart_peak_start_date,
                (SELECT c.period_key FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.album_id = a.id AND c.chart_type = 'album' AND c.period_type = 'seasonal' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.album_id = a.id AND c2.chart_type = 'album' AND c2.period_type = 'seasonal') ORDER BY c.period_start_date ASC LIMIT 1) as seasonal_chart_peak_period,
                (SELECT c.period_key FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.album_id = a.id AND c.chart_type = 'album' AND c.period_type = 'yearly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.album_id = a.id AND c2.chart_type = 'album' AND c2.period_type = 'yearly') ORDER BY c.period_start_date ASC LIMIT 1) as yearly_chart_peak_period,
                (SELECT COUNT(*) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.album_id = a.id AND c.chart_type = 'album' AND c.period_type = 'weekly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.album_id = a.id AND c2.chart_type = 'album' AND c2.period_type = 'weekly')) as weekly_chart_peak_weeks,
                (SELECT COUNT(*) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.album_id = a.id AND c.chart_type = 'album' AND c.period_type = 'seasonal' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.album_id = a.id AND c2.chart_type = 'album' AND c2.period_type = 'seasonal')) as seasonal_chart_peak_seasons,
                (SELECT COUNT(*) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.album_id = a.id AND c.chart_type = 'album' AND c.period_type = 'yearly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.album_id = a.id AND c2.chart_type = 'album' AND c2.period_type = 'yearly')) as yearly_chart_peak_years,
                """;
    }

    private boolean isFullListenSort(String sortBy) {
        return "first_full_listen".equals(sortBy)
                || "last_full_listen".equals(sortBy)
                || "full_album_plays".equals(sortBy);
    }

    private void appendFullListenDateFilter(StringBuilder sql, List<Object> params,
                                            String column, String date, String dateFrom,
                                            String dateTo, String mode) {
        if (mode == null || mode.isEmpty()) {
            return;
        }

        String expression = "lfl." + column;
        switch (mode) {
            case "isnull" -> sql.append(" AND ").append(expression).append(" IS NULL");
            case "isnotnull" -> sql.append(" AND ").append(expression).append(" IS NOT NULL");
            case "exact" -> {
                if (date != null && !date.isEmpty()) {
                    sql.append(" AND DATE(").append(expression).append(") = ?");
                    params.add(date);
                }
            }
            case "gte" -> {
                if (date != null && !date.isEmpty()) {
                    sql.append(" AND DATE(").append(expression).append(") >= ?");
                    params.add(date);
                }
            }
            case "lte" -> {
                if (date != null && !date.isEmpty()) {
                    sql.append(" AND DATE(").append(expression).append(") <= ?");
                    params.add(date);
                }
            }
            case "between" -> {
                if (dateFrom != null && !dateFrom.isEmpty()) {
                    sql.append(" AND DATE(").append(expression).append(") >= ?");
                    params.add(dateFrom);
                }
                if (dateTo != null && !dateTo.isEmpty()) {
                    sql.append(" AND DATE(").append(expression).append(") <= ?");
                    params.add(dateTo);
                }
            }
        }
    }

    private void appendFullAlbumPlaysFilter(StringBuilder sql, List<Object> params,
                                            Integer fullAlbumPlaysMin, Integer fullAlbumPlaysMax) {
        if (fullAlbumPlaysMin != null) {
            sql.append(" AND COALESCE(lfl.full_album_plays, 0) >= ?");
            params.add(fullAlbumPlaysMin);
        }
        if (fullAlbumPlaysMax != null) {
            sql.append(" AND COALESCE(lfl.full_album_plays, 0) <= ?");
            params.add(fullAlbumPlaysMax);
        }
    }

    private String buildFullListenStatsJson() {
        return fullListenCalculator.calculateAllAsJson();
    }

    private String fullListenStatsCte() {
        // Materialize once so SQLite can index album_id instead of reparsing and
        // scanning the entire JSON array for every album in each join.
        return """
                WITH last_full_listen AS MATERIALIZED (
                    SELECT CAST(json_extract(value, '$.albumId') AS INTEGER) AS album_id,
                           json_extract(value, '$.firstFullListenDate') AS first_full_listen_date,
                           json_extract(value, '$.lastFullListenDate') AS last_full_listen_date,
                           CAST(json_extract(value, '$.fullAlbumPlays') AS INTEGER) AS full_album_plays
                    FROM json_each(?)
                )
                """;
    }
}
