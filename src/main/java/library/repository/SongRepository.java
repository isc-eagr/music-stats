package library.repository;

import library.dto.CatalogBreakdownCounts;
import library.dto.SongStatsQuery;
import library.dto.SongStatsRow;
import library.util.LinkedSongSql;
import library.util.RandomSortUtils;
import library.util.SqlFilterHelper;
import library.util.ArtistFilterMode;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.stream.Collectors;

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

    /** How the list treats linked songs: every version on its own row, or all versions of a song as one. */
    public record VersionView(boolean combined, Set<Integer> hiddenSongIds) {
        public static final VersionView SEPARATE = new VersionView(false, Set.of());

        /** Fills in {@code {VERSIONS}}, the match for plays and chart rows that count for the song {@code s}. */
        private String apply(StringBuilder sql) {
            return sql.toString().replace("{VERSIONS}", LinkedSongSql.sameSong(combined));
        }

        /**
         * The needed columns over {@code {VERSIONS}}, one per line, and NULL for the rest. The group is looked up only
         * for the few songs that are linked.
         */
        private String columns(String columns, Predicate<String> needed) {
            return columns.lines().map(line -> {
                int alias = line.lastIndexOf(" as ");
                if (!needed.test(alias(line))) {
                    return "NULL" + line.substring(alias) + "\n";
                }
                if (!combined) {
                    return line + "\n";
                }
                String value = line.substring(0, alias).strip();
                return "CASE WHEN s.id IN (SELECT song_id FROM song_link_group_member) THEN " + value
                        + " ELSE " + value.replace("{VERSIONS}", "= s.id") + " END" + line.substring(alias) + "\n";
            }).collect(Collectors.joining());
        }

        private void appendHidden(StringBuilder sql, List<Object> params) {
            if (!hiddenSongIds.isEmpty()) {
                sql.append(" AND s.id NOT IN (SELECT value FROM json_each(?)) ");
                params.add(hiddenSongIds.toString());
            }
        }
    }

    public List<SongStatsRow> findSongsWithStats(SongStatsQuery query) {
        return findSongsWithStats(query, VersionView.SEPARATE);
    }

    /**
     * The songs matching the filters, one page at a time. Combined, plays, listening dates and charts are the whole
     * group's on every version, while the other attributes stay each version's own; the hidden versions are left out.
     */
    public List<SongStatsRow> findSongsWithStats(SongStatsQuery query, VersionView versions) {
        String order = songSortOrder(query);
        if (!query.includeExpensiveStats()) {
            return querySongs(query, versions, order, column -> false, null, (rs, rowNum) -> SongStatsRow.from(rs));
        }
        // Chart and period columns are slow, so finding the page works out only the ones it sorts by
        Set<String> sortColumns = Set.copyOf(List.of(order.split("\\W+")));
        List<Integer> pageIds = querySongs(query, versions, order, sortColumns::contains, null, (rs, rowNum) -> rs.getInt("id"));
        if (pageIds.isEmpty()) {
            return List.of();
        }
        Map<Integer, SongStatsRow> rows = new HashMap<>();
        querySongs(query, versions, "", column -> true, pageIds, (rs, rowNum) -> SongStatsRow.from(rs))
                .forEach(row -> rows.put(row.id(), row));
        return pageIds.stream().map(rows::get).filter(Objects::nonNull).toList();
    }

    /** One page of the list in the given order, or exactly {@code songIds} when they are already known. */
    private <T> List<T> querySongs(SongStatsQuery query, VersionView versions, String order, Predicate<String> slowColumns,
                                   List<Integer> songIds, RowMapper<T> mapper) {
        List<Object> params = new ArrayList<>();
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
                COALESCE(s.release_date, alb.release_date) as release_date,
                s.length_seconds,
                CASE WHEN s.single_cover IS NOT NULL OR EXISTS (SELECT 1 FROM SongImage WHERE song_id = s.id) THEN 1 ELSE 0 END as has_image,
                gender.name as gender_name,
                COALESCE(s.override_gender_id, ar.gender_id) as gender_id,
                COALESCE(play_stats.play_count, 0) as play_count,
                COALESCE(play_stats.vatito_play_count, 0) as vatito_play_count,
                COALESCE(play_stats.robertlover_play_count, 0) as robertlover_play_count,
                COALESCE(play_stats.linked_seconds, s.length_seconds * play_stats.play_count, 0) as time_listened,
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
        sql.append(versions.columns("""
                (SELECT MIN(b.peak_position) FROM billboard_hot100_debut b WHERE b.song_id {VERSIONS}) as billboard_peak,
                (SELECT MAX(b.weeks_on_chart) FROM billboard_hot100_debut b WHERE b.song_id {VERSIONS}) as billboard_weeks,
                (SELECT MAX(b.weeks_at_peak) FROM billboard_hot100_debut b WHERE b.song_id {VERSIONS}) as billboard_weeks_at_peak,
                (SELECT MIN(ce.position) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id {VERSIONS} AND c.chart_type = 'song' AND c.period_type = 'seasonal') as seasonal_chart_peak,
                (SELECT COUNT(DISTINCT ce.chart_date) FROM trl_chart_entry ce INNER JOIN trl_debut td ON td.id = ce.debut_id WHERE td.song_id {VERSIONS}) as trl_days,
                (SELECT COUNT(DISTINCT ce2.chart_date) FROM trl_chart_entry ce2 INNER JOIN trl_debut td2 ON td2.id = ce2.debut_id WHERE td2.song_id {VERSIONS} AND ce2.position = (SELECT MIN(ce3.position) FROM trl_chart_entry ce3 INNER JOIN trl_debut td3 ON td3.id = ce3.debut_id WHERE td3.song_id {VERSIONS})) as trl_days_at_peak,
                (SELECT MIN(ce.position) FROM trl_chart_entry ce INNER JOIN trl_debut td ON td.id = ce.debut_id WHERE td.song_id {VERSIONS}) as trl_peak,
                (SELECT COUNT(DISTINCT e.chart_date) FROM vatos_cuntdown_entry e WHERE e.song_id {VERSIONS} AND e.is_close_call = 0) as vatos_cuntdown_days,
                (SELECT COUNT(DISTINCT e2.chart_date) FROM vatos_cuntdown_entry e2 WHERE e2.song_id {VERSIONS} AND e2.is_close_call = 0 AND e2.position = (SELECT MIN(e3.position) FROM vatos_cuntdown_entry e3 WHERE e3.song_id {VERSIONS} AND e3.is_close_call = 0)) as vatos_cuntdown_days_at_peak,
                (SELECT MIN(e.position) FROM vatos_cuntdown_entry e WHERE e.song_id {VERSIONS} AND e.is_close_call = 0) as vatos_cuntdown_peak,
                (SELECT MIN(ce.position) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id {VERSIONS} AND c.chart_type = 'song' AND c.period_type = 'weekly') as weekly_chart_peak,
                (SELECT COUNT(DISTINCT c.id) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id {VERSIONS} AND c.chart_type = 'song' AND c.period_type = 'weekly') as weekly_chart_weeks,
                (SELECT MIN(ce.position) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id {VERSIONS} AND c.chart_type = 'song' AND c.period_type = 'yearly') as yearly_chart_peak,
                (SELECT c.period_start_date FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id {VERSIONS} AND c.chart_type = 'song' AND c.period_type = 'weekly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id {VERSIONS} AND c2.chart_type = 'song' AND c2.period_type = 'weekly') ORDER BY c.period_start_date ASC LIMIT 1) as weekly_chart_peak_start_date,
                (SELECT c.period_start_date FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id {VERSIONS} AND c.chart_type = 'song' AND c.period_type = 'seasonal' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id {VERSIONS} AND c2.chart_type = 'song' AND c2.period_type = 'seasonal') ORDER BY c.period_start_date ASC LIMIT 1) as seasonal_chart_peak_start_date,
                (SELECT c.period_key FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id {VERSIONS} AND c.chart_type = 'song' AND c.period_type = 'seasonal' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id {VERSIONS} AND c2.chart_type = 'song' AND c2.period_type = 'seasonal') ORDER BY c.period_start_date ASC LIMIT 1) as seasonal_chart_peak_period,
                (SELECT c.period_key FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id {VERSIONS} AND c.chart_type = 'song' AND c.period_type = 'yearly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id {VERSIONS} AND c2.chart_type = 'song' AND c2.period_type = 'yearly') ORDER BY c.period_start_date ASC LIMIT 1) as yearly_chart_peak_period,
                (SELECT COUNT(*) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id {VERSIONS} AND c.chart_type = 'song' AND c.period_type = 'weekly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id {VERSIONS} AND c2.chart_type = 'song' AND c2.period_type = 'weekly')) as weekly_chart_peak_weeks,
                (SELECT COUNT(*) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id {VERSIONS} AND c.chart_type = 'song' AND c.period_type = 'seasonal' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id {VERSIONS} AND c2.chart_type = 'song' AND c2.period_type = 'seasonal')) as seasonal_chart_peak_seasons,
                (SELECT COUNT(*) FROM ChartEntry ce INNER JOIN Chart c ON ce.chart_id = c.id WHERE ce.song_id {VERSIONS} AND c.chart_type = 'song' AND c.period_type = 'yearly' AND ce.position = (SELECT MIN(ce2.position) FROM ChartEntry ce2 INNER JOIN Chart c2 ON ce2.chart_id = c2.id WHERE ce2.song_id {VERSIONS} AND c2.chart_type = 'song' AND c2.period_type = 'yearly')) as yearly_chart_peak_years,
                """, slowColumns));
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
        appendPlayStatsJoin(sql, params, query, versions, slowColumns, songIds);
        if (songIds != null) {
            sql.append(" WHERE s.id IN (SELECT value FROM json_each(?))");
            params.add(songIds.toString());
        } else {
            sql.append(" WHERE 1=1 ");
            versions.appendHidden(sql, params);
            appendSongFilters(sql, params, query);
            sql.append(order).append(" LIMIT ? OFFSET ?");
            params.add(query.limit());
            params.add(query.offset());
        }
        return jdbcTemplate.query(versions.apply(sql), mapper, params.toArray());
    }

    /** The linked versions that match the filters when plays, dates and charts count for the whole group. */
    public List<Integer> findMatchingLinkedSongIds(SongStatsQuery query) {
        List<Object> params = new ArrayList<>();
        String sql = matchingSongs("SELECT s.id ", " AND s.id IN (SELECT song_id FROM song_link_group_member) ",
                query, new VersionView(true, Set.of()), params);
        return jdbcTemplate.queryForList(sql, Integer.class, params.toArray());
    }

    public long countSongsWithFilters(SongStatsQuery query, VersionView versions) {
        List<Object> params = new ArrayList<>();
        Long count = jdbcTemplate.queryForObject(matchingSongs("SELECT COUNT(*) ", "", query, versions, params),
                Long.class, params.toArray());
        return count != null ? count : 0;
    }

    /** Effective song gender, genre, ethnicity, language and country: song override, then album, then artist. */
    private static final String BREAKDOWN_COLUMNS = "COALESCE(s.override_gender_id, ar.gender_id) AS bd_gender, "
            + "COALESCE(s.override_genre_id, alb.override_genre_id, ar.genre_id) AS bd_genre, "
            + "COALESCE(s.override_ethnicity_id, ar.ethnicity_id) AS bd_ethnicity, "
            + "COALESCE(s.override_language_id, alb.override_language_id, ar.language_id) AS bd_language, "
            + "ar.country AS bd_country";

    /**
     * Count the filtered songs per effective gender, genre, ethnicity, language and country in one GROUP BY,
     * for the list page's breakdown tiles.
     */
    public CatalogBreakdownCounts countSongBreakdownsWithFilters(SongStatsQuery query, VersionView versions) {
        List<Object> params = new ArrayList<>();
        String sql = matchingSongs("SELECT " + BREAKDOWN_COLUMNS + ", COUNT(*) as cnt ", "", query, versions, params)
                + " GROUP BY bd_gender, bd_genre, bd_ethnicity, bd_language, bd_country";
        return BreakdownRows.collect(jdbcTemplate, sql, params);
    }

    /** A query over the songs matching the list filters, without the list's own columns, order and page. */
    private String matchingSongs(String select, String condition, SongStatsQuery query, VersionView versions, List<Object> params) {
        StringBuilder sql = new StringBuilder(select).append("""
                FROM Song s
                LEFT JOIN Artist ar ON s.artist_id = ar.id
                LEFT JOIN Album alb ON s.album_id = alb.id
                """);
        if (onlyPlayedSongs(query) || query.playCountMin() != null || query.playCountMax() != null) {
            appendPlayStatsJoin(sql, params, query, versions, column -> false, null);
        }
        sql.append(" WHERE 1=1 ").append(condition);
        versions.appendHidden(sql, params);
        appendSongFilters(sql, params, query);
        return versions.apply(sql);
    }

    /** Picked accounts and listening dates leave out the songs without such plays; excluded accounts only stop counting. */
    private static boolean onlyPlayedSongs(SongStatsQuery query) {
        return hasAccounts(query, "includes") || hasText(query.listenedDateFrom()) || hasText(query.listenedDateTo());
    }

    private static boolean hasAccounts(SongStatsQuery query, String mode) {
        return query.accounts() != null && !query.accounts().isEmpty() && mode.equalsIgnoreCase(query.accountMode());
    }

    private static boolean hasText(String value) {
        return value != null && !value.isEmpty();
    }

    /** Which plays count: the picked accounts and listening dates. */
    private static String playFilter(SongStatsQuery query, List<Object> filterParams) {
        StringBuilder filter = new StringBuilder();
        for (String mode : List.of("includes", "excludes")) {
            if (hasAccounts(query, mode)) {
                filter.append(" AND p.account ").append("excludes".equals(mode) ? "NOT IN (" : "IN (")
                        .append(String.join(",", query.accounts().stream().map(account -> "?").toList())).append(")");
                filterParams.addAll(query.accounts());
            }
        }
        if (hasText(query.listenedDateFrom())) {
            filter.append(" AND DATE(p.play_date) >= DATE(?)");
            filterParams.add(query.listenedDateFrom());
        }
        if (hasText(query.listenedDateTo())) {
            filter.append(" AND DATE(p.play_date) <= DATE(?)");
            filterParams.add(query.listenedDateTo());
        }
        return filter.toString();
    }

    /** One version of a linked song and the plays the list counts for it. */
    public record VersionPlays(String name, String artistName, String albumName, int plays, int vatitoPlays, int robertloverPlays) {
    }

    /** Every version of the linked ones among these songs, most played first. */
    public Map<Integer, List<VersionPlays>> findVersionPlays(List<Integer> songIds, SongStatsQuery query) {
        List<Object> params = new ArrayList<>();
        String sql = """
                SELECT m.song_id AS listed_id, vs.name, var.name AS artist_name, val.name AS album_name, COUNT(p.id) AS plays,
                       COALESCE(SUM(p.account = 'vatito'), 0) AS vatito_plays,
                       COALESCE(SUM(p.account = 'robertlover'), 0) AS robertlover_plays
                FROM song_link_group_member m
                JOIN song_link_group_member v ON v.group_id = m.group_id
                JOIN Song vs ON vs.id = v.song_id
                JOIN Artist var ON var.id = vs.artist_id
                LEFT JOIN Album val ON val.id = vs.album_id
                LEFT JOIN Play p ON p.song_id = vs.id""" + playFilter(query, params) + """

                WHERE m.song_id IN (SELECT value FROM json_each(?))
                GROUP BY m.song_id, vs.id
                ORDER BY plays DESC, vs.name COLLATE NOCASE, vs.id
                """;
        params.add(songIds.toString());
        Map<Integer, List<VersionPlays>> result = new HashMap<>();
        jdbcTemplate.query(sql, (RowCallbackHandler) rs -> result.computeIfAbsent(rs.getInt("listed_id"), id -> new ArrayList<>())
                .add(new VersionPlays(rs.getString("name"), rs.getString("artist_name"), rs.getString("album_name"),
                        rs.getInt("plays"), rs.getInt("vatito_plays"), rs.getInt("robertlover_plays"))), params.toArray());
        return result;
    }

    /** The name a "value as name," column line ends in. */
    private static String alias(String line) {
        return line.substring(line.lastIndexOf(" as ") + 4).replace(",", "").strip();
    }

    /**
     * Joins {@code play_stats}: the plays that count for each song, or for its whole linked group when combined.
     * Periods not asked for stay 0, and {@code songIds} limits the counting to those songs (null counts them all).
     */
    private static void appendPlayStatsJoin(StringBuilder sql, List<Object> params, SongStatsQuery query,
                                            VersionView versions, Predicate<String> periods, List<Integer> songIds) {
        List<Object> filterParams = new ArrayList<>();
        String filter = playFilter(query, filterParams);
        String periodColumns = """
                COUNT(DISTINCT DATE(p.play_date)) as days_listened,
                COUNT(DISTINCT strftime('%Y-%W', p.play_date)) as weeks_listened,
                COUNT(DISTINCT strftime('%Y-%m', p.play_date)) as months_listened,
                COUNT(DISTINCT strftime('%Y', p.play_date)) as years_listened,
                """.lines()
                .map(line -> (periods.test(alias(line)) ? line : "0" + line.substring(line.lastIndexOf(" as "))) + "\n")
                .collect(Collectors.joining());
        String stats = """
                COUNT(*) as play_count,
                SUM(CASE WHEN p.account = 'vatito' THEN 1 ELSE 0 END) as vatito_play_count,
                SUM(CASE WHEN p.account = 'robertlover' THEN 1 ELSE 0 END) as robertlover_play_count,
                """ + periodColumns + """
                MIN(p.play_date) as first_listened,
                MAX(p.play_date) as last_listened,
                """;
        sql.append(onlyPlayedSongs(query) ? " INNER JOIN (" : " LEFT JOIN (")
                .append(" SELECT p.song_id, ").append(stats).append(" NULL as linked_seconds FROM Play p WHERE 1=1 ").append(filter);
        params.addAll(filterParams);
        if (query.songIdsFilter() != null && !query.songIdsFilter().isEmpty()) {
            sql.append(" AND p.song_id IN (")
                    .append(String.join(",", query.songIdsFilter().stream().map(id -> "?").toList())).append(") ");
            params.addAll(query.songIdsFilter());
        }
        if (songIds != null) {
            sql.append(" AND p.song_id IN (SELECT value FROM json_each(?))");
            params.add(songIds.toString());
        }
        if (versions.combined()) {
            sql.append(" AND p.song_id NOT IN (SELECT song_id FROM song_link_group_member)");
        }
        sql.append(" GROUP BY p.song_id");
        if (versions.combined()) {
            // Each version plays at its own length, so the group's listening time adds them up play by play
            sql.append("""
                     UNION ALL
                    SELECT v.song_id, g.play_count, g.vatito_play_count, g.robertlover_play_count,
                           g.days_listened, g.weeks_listened, g.months_listened, g.years_listened,
                           g.first_listened, g.last_listened, g.linked_seconds
                    FROM (
                        SELECT o.group_id, """).append(' ').append(stats).append("""
                         COALESCE(SUM(os.length_seconds), 0) as linked_seconds
                        FROM song_link_group_member o
                        JOIN Song os ON os.id = o.song_id
                        JOIN Play p ON p.song_id = o.song_id
                        WHERE 1=1 """).append(filter).append("""
                         GROUP BY o.group_id
                    ) g JOIN song_link_group_member v ON v.group_id = g.group_id
                    """);
            params.addAll(filterParams);
        }
        sql.append(") play_stats ON play_stats.song_id = s.id ");
    }

    /** Appends the list filters. Account and listening date filters live in the play_stats join. */
    private void appendSongFilters(StringBuilder sql, List<Object> params, SongStatsQuery query) {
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

        if (query.songIdsFilter() != null && !query.songIdsFilter().isEmpty()) {
            sql.append(" AND s.id IN (")
                    .append(String.join(",", query.songIdsFilter().stream().map(id -> "?").toList())).append(") ");
            params.addAll(query.songIdsFilter());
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
                    sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id {VERSIONS})) = DATE(?)");
                    params.add(firstListenedDate);
                }
                case "gte" -> {
                    sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id {VERSIONS})) >= DATE(?)");
                    params.add(firstListenedDate);
                }
                case "lte" -> {
                    sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id {VERSIONS})) <= DATE(?)");
                    params.add(firstListenedDate);
                }
            }
        }
        
        // First listened between filter
        if ("between".equals(firstListenedDateMode) && firstListenedDateFrom != null && !firstListenedDateFrom.trim().isEmpty()
                && firstListenedDateTo != null && !firstListenedDateTo.trim().isEmpty()) {
            sql.append(" AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id {VERSIONS})) >= DATE(?) AND DATE((SELECT MIN(play_date) FROM Play WHERE song_id {VERSIONS})) <= DATE(?)");
            params.add(firstListenedDateFrom);
            params.add(firstListenedDateTo);
        }
        
        // Last listened date filter
        if (lastListenedDate != null && !lastListenedDate.trim().isEmpty() && lastListenedDateMode != null) {
            switch (lastListenedDateMode) {
                case "exact" -> {
                    sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id {VERSIONS})) = DATE(?)");
                    params.add(lastListenedDate);
                }
                case "gte" -> {
                    sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id {VERSIONS})) >= DATE(?)");
                    params.add(lastListenedDate);
                }
                case "lte" -> {
                    sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id {VERSIONS})) <= DATE(?)");
                    params.add(lastListenedDate);
                }
            }
        }
        
        // Last listened between filter
        if ("between".equals(lastListenedDateMode) && lastListenedDateFrom != null && !lastListenedDateFrom.trim().isEmpty()
                && lastListenedDateTo != null && !lastListenedDateTo.trim().isEmpty()) {
            sql.append(" AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id {VERSIONS})) >= DATE(?) AND DATE((SELECT MAX(play_date) FROM Play WHERE song_id {VERSIONS})) <= DATE(?)");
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
        
        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "{VERSIONS}", "song", "weekly", "weeks",
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartDateFrom, weeklyChartDateTo, weeklyChartSeason,
                weeklyChartPeakWeeks, weeklyChartPeakWeeksMode);

        appendSongTrlFilter(sql, params, trlPeak, trlPeakMode, trlDays, trlDaysAtPeak, trlDaysAtPeakMode, trlDateFrom, trlDateTo);
        appendSongVatosCuntdownFilter(sql, params, vatosCuntdownPeak, vatosCuntdownPeakMode, vatosCuntdownDays, vatosCuntdownDaysAtPeak, vatosCuntdownDaysAtPeakMode, vatosCuntdownDateFrom, vatosCuntdownDateTo);
        appendSongBillboardFilter(sql, params, billboardPeak, billboardPeakMode, billboardWeeks, billboardWeeksAtPeak, billboardWeeksAtPeakMode, billboardDateFrom, billboardDateTo);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "{VERSIONS}", "song", "seasonal", "seasons",
                seasonalChartPeak, seasonalChartSeasons, seasonalChartDateFrom, seasonalChartDateTo, seasonalChartSeason);

        SqlFilterHelper.appendChartStatsFilter(sql, params, "ce.song_id", "{VERSIONS}", "song", "yearly", "years",
                yearlyChartPeak, yearlyChartYears, yearlyChartDateFrom, yearlyChartDateTo, null);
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

    private String songSortOrder(SongStatsQuery query) {
        List<String> clauses = new ArrayList<>();
        List<String> appliedSorts = new ArrayList<>();

        String effectiveSortBy = query.sortBy() != null ? query.sortBy() : "name";
        boolean hasSecondSort = query.sortBy2() != null && !query.sortBy2().isBlank();
        boolean hasThirdSort = query.sortBy3() != null && !query.sortBy3().isBlank();

        appendSongSortClause(clauses, appliedSorts, effectiveSortBy, query.sortDirection(), !hasSecondSort, query.randomSeed());
        appendSongSortClause(clauses, appliedSorts, query.sortBy2(), query.sortDirection2(), !hasThirdSort, query.randomSeed());
        appendSongSortClause(clauses, appliedSorts, query.sortBy3(), query.sortDirection3(), true, query.randomSeed());

        clauses.add("play_count DESC");
        clauses.add("s.name COLLATE NOCASE");
        clauses.add("s.id");
        return " ORDER BY " + String.join(", ", clauses);
    }

    private void appendSongSortClause(List<String> clauses, List<String> appliedSorts, String sortBy, String sortDirection, boolean allowInternalTieBreakers, Integer randomSeed) {
        if (sortBy == null || sortBy.isBlank() || appliedSorts.contains(sortBy)) {
            return;
        }

        String dir = "desc".equalsIgnoreCase(sortDirection) ? "DESC" : "ASC";
        String nullsOrder = "desc".equalsIgnoreCase(sortDirection) ? "NULLS LAST" : "NULLS FIRST";
        String clause = switch (sortBy) {
            case "artist" -> "ar.name COLLATE NOCASE " + dir;
            case "album" -> "alb.name COLLATE NOCASE " + dir + " " + nullsOrder;
            case "country" -> "ar.country COLLATE NOCASE " + dir + " " + nullsOrder;
            case "ethnicity" -> "e.name COLLATE NOCASE " + dir + " " + nullsOrder;
            case "featured_artist_count" -> "featured_artist_count " + dir;
            case "release_date" -> "COALESCE(s.release_date, alb.release_date) " + dir + " " + nullsOrder;
            case "genre" -> "genre_name COLLATE NOCASE " + dir + " " + nullsOrder;
            case "language" -> "language_name COLLATE NOCASE " + dir + " " + nullsOrder;
            case "legacy_plays" -> "robertlover_play_count " + dir;
            case "length" -> "s.length_seconds " + dir + " " + nullsOrder;
            case "plays" -> "play_count " + dir;
            case "primary_plays" -> "vatito_play_count " + dir;
            case "track_number" -> "s.track_number " + dir + " " + nullsOrder;
            case "subgenre" -> "subgenre_name COLLATE NOCASE " + dir + " " + nullsOrder;
            case "time" -> "time_listened " + dir;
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
            default -> "s.name COLLATE NOCASE " + dir;
        };

        clauses.add(clause);
        appliedSorts.add(sortBy);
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
        sql.append("WHERE td.song_id {VERSIONS}");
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
            sql.append("WHERE td.song_id {VERSIONS}");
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
        sql.append("WHERE e.song_id {VERSIONS} AND e.is_close_call = 0");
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
            sql.append("WHERE e.song_id {VERSIONS} AND e.is_close_call = 0");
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
        sql.append("WHERE b.song_id {VERSIONS}");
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
            sql.append("WHERE b.song_id {VERSIONS}");
            SqlFilterHelper.appendDateRangeBounds(sql, params, "b.chart_date", dateFrom, dateTo);
            sql.append(" GROUP BY b.position ORDER BY b.position ASC LIMIT 1");
            sql.append(") peak_stats WHERE 1=1");
            SqlFilterHelper.appendNumericComparison(sql, params, "peak_stats.weeks_at_peak", weeksAtPeak, weeksAtPeakMode, ">=");
            sql.append(")");
        }
    }
    
}
