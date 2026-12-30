package library.service;

import library.util.SongVersions;
import library.util.WeekSql;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/**
 * Consistency ranks: an item's position among all items of its catalog by days / weeks / months / years
 * with plays. Ties go to the higher share of periods since the first play (the later first play),
 * then to more plays. Gender ranks use the same order within the gender (a song's override wins over its artist's).
 * Counts every account and every date (~1 s over the full Play table), so pages load it in the background.
 */
@Service
public class ConsistencyRankService {

    public enum Catalog {
        ARTISTS("s.artist_id", "JOIN Artist ar ON ar.id = st.id", "ar.gender_id"),
        ALBUMS("s.album_id", "JOIN Album item ON item.id = st.id JOIN Artist ar ON ar.id = item.artist_id", "ar.gender_id"),
        SONGS("s.id", "JOIN Song item ON item.id = CASE WHEN st.id = :entry THEN :id ELSE st.id END JOIN Artist ar ON ar.id = item.artist_id",
                "COALESCE(item.override_gender_id, ar.gender_id)");

        private final String key;
        private final String artistJoin;
        private final String genderId;

        Catalog(String key, String artistJoin, String genderId) {
            this.key = key;
            this.artistJoin = artistJoin;
            this.genderId = genderId;
        }

        public static Optional<Catalog> fromPath(String path) {
            for (Catalog catalog : values()) {
                if (catalog.name().equalsIgnoreCase(path)) {
                    return Optional.of(catalog);
                }
            }
            return Optional.empty();
        }
    }

    public record PeriodRank(int rank, Integer genderRank) {}

    public record ConsistencyRanks(String genderName, Map<String, PeriodRank> periods) {}

    /** Period key, its distinct-count column, and the first-play bucket that orders ties by share. */
    private static final List<String[]> PERIODS = List.of(
            new String[] {"days", "d", "DATE(st.first_play)"},
            new String[] {"weeks", "w", WeekSql.number("st.first_play")},
            new String[] {"months", "m", "strftime('%Y-%m', st.first_play)"},
            new String[] {"years", "y", "strftime('%Y', st.first_play)"});

    private final JdbcTemplate jdbcTemplate;

    public ConsistencyRankService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /** Linked versions rank as one song, which goes by this song's own gender on its page. */
    public Optional<ConsistencyRanks> findRanks(Catalog catalog, int id, SongVersions versions) {
        int entry = catalog == Catalog.SONGS ? versions.entryOf(id) : id;
        String sql = buildSql(catalog, versions).replace(":entry", String.valueOf(entry)).replace(":id", String.valueOf(id));
        List<ConsistencyRanks> rows = jdbcTemplate.query(sql, (rs, rowNum) -> {
            Map<String, PeriodRank> periods = new LinkedHashMap<>();
            for (String[] period : PERIODS) {
                int genderRank = rs.getInt(period[1] + "_grank");
                periods.put(period[0], new PeriodRank(rs.getInt(period[1] + "_rank"), rs.wasNull() ? null : genderRank));
            }
            return new ConsistencyRanks(rs.getString("gender_name"), periods);
        }, entry);
        return rows.stream().findFirst();
    }

    private static String buildSql(Catalog catalog, SongVersions versions) {
        StringBuilder ranks = new StringBuilder();
        for (String[] period : PERIODS) {
            String order = "st." + period[1] + " DESC, " + period[2] + " DESC, st.plays DESC, st.id";
            ranks.append(",\n           ROW_NUMBER() OVER (ORDER BY ").append(order).append(") AS ").append(period[1]).append("_rank")
                 .append(",\n           CASE WHEN ").append(catalog.genderId).append(" IS NOT NULL THEN ROW_NUMBER() OVER (PARTITION BY ")
                 .append(catalog.genderId).append(" ORDER BY ").append(order).append(") END AS ").append(period[1]).append("_grank");
        }
        // Linked songs are the only ones counted across versions, so everything else skips that step
        boolean linked = catalog == Catalog.SONGS && !versions.entryBySong().isEmpty();
        String stats = linked
                ? stats(catalog.key, "", "AND s.id NOT IN (SELECT song_id FROM song_entry)") + "\nUNION ALL\n"
                        + stats("se.entry_id", "JOIN song_entry se ON se.song_id = s.id", "")
                : stats(catalog.key, "", "");
        return """
            WITH %5$s, stats AS MATERIALIZED (
                %1$s
            ), ranked AS (
                SELECT st.id, %3$s AS gender_id%4$s
                FROM stats st
                %2$s
            )
            SELECT ranked.*, g.name AS gender_name
            FROM ranked
            LEFT JOIN Gender g ON g.id = ranked.gender_id
            WHERE ranked.id = ?
            """.formatted(stats, catalog.artistJoin, catalog.genderId, ranks, versions.cte());
    }

    /** Periods with plays, first play and plays per item. */
    private static String stats(String key, String join, String condition) {
        return """
            SELECT %1$s AS id,
                   COUNT(DISTINCT DATE(p.play_date)) AS d,
                   COUNT(DISTINCT %4$s) AS w,
                   COUNT(DISTINCT strftime('%%Y-%%m', p.play_date)) AS m,
                   COUNT(DISTINCT strftime('%%Y', p.play_date)) AS y,
                   MIN(p.play_date) AS first_play,
                   COUNT(*) AS plays
            FROM Play p
            JOIN Song s ON s.id = p.song_id
            %2$s
            WHERE %1$s IS NOT NULL AND p.play_date IS NOT NULL %3$s
            GROUP BY %1$s""".formatted(key, join, condition, WeekSql.number("p.play_date"));
    }
}
