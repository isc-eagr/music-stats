package library.service;

import jakarta.annotation.PostConstruct;
import library.dto.ChartEntryDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

/**
 * Keeps the stored weekly charts equal to the plays, so nobody has to generate them.
 *
 * <p>Database triggers queue the weeks a play or album change touches in chart_regeneration_pending, whichever code
 * path (or script) made the change. The queue is worked off after every request that writes and once a minute; a week
 * still in progress waits there until it ends. Once a day, while nobody is using the app, a full pass compares every
 * week as a safety net.
 */
@Service
public class WeeklyChartSyncService {

    private static final Logger logger = LoggerFactory.getLogger(WeeklyChartSyncService.class);
    private static final List<String> CHART_TYPES = List.of("song", "album");
    private static final Duration FULL_CHECK_EVERY = Duration.ofDays(1);
    /** The full check slows pages down for several seconds, so it waits for a break this long, up to a day. */
    private static final Duration QUIET_TIME = Duration.ofMinutes(10);

    /** Also in db_consolidated.sql. A changed body needs a new trigger name, since existing triggers are kept. */
    static final List<String> TRIGGERS = List.of(
        playTrigger("weekly_chart_play_insert", "AFTER INSERT ON Play", "NEW"),
        playTrigger("weekly_chart_play_delete", "AFTER DELETE ON Play", "OLD"),
        """
        CREATE TRIGGER IF NOT EXISTS weekly_chart_play_update
        AFTER UPDATE OF song_id, play_date ON Play
        WHEN OLD.song_id IS NOT NEW.song_id OR OLD.play_date IS NOT NEW.play_date
        BEGIN
        %s
        %s
        END""".formatted(queuePlayWeek("OLD"), queuePlayWeek("NEW")),
        """
        CREATE TRIGGER IF NOT EXISTS weekly_chart_song_album
        AFTER UPDATE OF album_id ON Song
        WHEN OLD.album_id IS NOT NEW.album_id
        BEGIN
            INSERT OR IGNORE INTO chart_regeneration_pending (period_key, chart_type, created_at)
            SELECT DISTINCT %s, 'album', datetime('now')
            FROM Play p WHERE p.song_id = NEW.id AND p.play_date IS NOT NULL;
        END""".formatted(ChartService.weekKeySql("p.play_date")));

    private final JdbcTemplate jdbcTemplate;
    private final ChartService chartService;
    private final OverviewCacheService overviewCacheService;
    private final TransactionTemplate transactionTemplate;
    private volatile Instant lastRequest = Instant.now();
    private Instant nextFullCheck = lastRequest;

    public WeeklyChartSyncService(JdbcTemplate jdbcTemplate, ChartService chartService,
                                  OverviewCacheService overviewCacheService, PlatformTransactionManager transactionManager) {
        this.jdbcTemplate = jdbcTemplate;
        this.chartService = chartService;
        this.overviewCacheService = overviewCacheService;
        this.transactionTemplate = new TransactionTemplate(transactionManager);
    }

    private static String playTrigger(String name, String event, String row) {
        return "CREATE TRIGGER IF NOT EXISTS " + name + "\n" + event + "\nBEGIN\n" + queuePlayWeek(row) + "\nEND";
    }

    /** Queues both charts of the play's week. OR IGNORE also skips a malformed date, which has no week. */
    private static String queuePlayWeek(String row) {
        return """
                INSERT OR IGNORE INTO chart_regeneration_pending (period_key, chart_type, created_at)
                SELECT %s, t.chart_type, datetime('now')
                FROM (SELECT 'song' AS chart_type UNION ALL SELECT 'album') t
                WHERE %s.song_id IS NOT NULL AND %s.play_date IS NOT NULL;"""
            .formatted(ChartService.weekKeySql(row + ".play_date"), row, row).indent(4).stripTrailing();
    }

    @PostConstruct
    public void initialize() {
        jdbcTemplate.execute("""
            CREATE TABLE IF NOT EXISTS chart_regeneration_pending (
                period_key TEXT NOT NULL,
                chart_type TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (period_key, chart_type)
            )
            """);
        TRIGGERS.forEach(jdbcTemplate::execute);
    }

    /** Re-ranks the queued weeks that have ended. Returns how many charts changed. */
    @Scheduled(initialDelay = 1, fixedDelay = 1, timeUnit = TimeUnit.MINUTES)
    public synchronized int syncQueuedCharts() {
        record Queued(String periodKey, String chartType) {}
        List<Queued> queue = jdbcTemplate.query(
            "SELECT period_key, chart_type FROM chart_regeneration_pending ORDER BY period_key, chart_type DESC",
            (rs, i) -> new Queued(rs.getString("period_key"), rs.getString("chart_type")));
        int changed = 0;
        for (Queued chart : queue) {
            if (!chartService.isWeekComplete(chart.periodKey())) {
                continue;
            }
            try {
                if (Boolean.TRUE.equals(transactionTemplate.execute(status -> syncChart(chart.chartType(), chart.periodKey())))) {
                    changed++;
                }
            } catch (RuntimeException e) {
                // Stays queued, so the next run tries again
                logger.error("Weekly {} chart {} could not be updated", chart.chartType(), chart.periodKey(), e);
            }
        }
        if (changed > 0) {
            overviewCacheService.invalidate(ChartOverviewService.Chart.WEEKLY.source() + ":");
            logger.info("Updated {} weekly chart(s) from the plays", changed);
        }
        return changed;
    }

    /** Someone is using the app, so the full check waits. */
    public void noteRequest() {
        lastRequest = Instant.now();
    }

    @Scheduled(initialDelay = 1, fixedDelay = 1, timeUnit = TimeUnit.MINUTES)
    public void runFullCheckWhenQuiet() {
        runFullCheckWhenQuiet(Instant.now());
    }

    /** Runs the full check when it is due and the app is quiet, or a day late when it never is. */
    public boolean runFullCheckWhenQuiet(Instant now) {
        boolean quiet = !now.isBefore(lastRequest.plus(QUIET_TIME));
        if (now.isBefore(nextFullCheck) || (!quiet && now.isBefore(nextFullCheck.plus(FULL_CHECK_EVERY)))) {
            return false;
        }
        nextFullCheck = now.plus(FULL_CHECK_EVERY);
        syncAllCharts();
        return true;
    }

    /** Safety net for changes the triggers cannot see: compares every ended week with its plays and fixes the odd ones. */
    public int syncAllCharts() {
        List<String> periodKeys = jdbcTemplate.queryForList("""
            SELECT DISTINCT %s AS period_key FROM Play WHERE song_id IS NOT NULL AND play_date IS NOT NULL
            UNION
            SELECT period_key FROM Chart WHERE period_type = 'weekly'
            ORDER BY period_key
            """.formatted(ChartService.weekKeySql("play_date")), String.class);
        for (String periodKey : periodKeys) {
            if (periodKey == null || !chartService.isWeekComplete(periodKey)) {
                continue;
            }
            for (String chartType : CHART_TYPES) {
                Integer chartId = findChartId(chartType, periodKey);
                if (chartId == null || !storedEntries(chartType, chartId).equals(rank(chartType, periodKey))) {
                    jdbcTemplate.update("""
                        INSERT OR IGNORE INTO chart_regeneration_pending (period_key, chart_type, created_at)
                        VALUES (?, ?, datetime('now'))
                        """, periodKey, chartType);
                }
            }
        }
        return syncQueuedCharts();
    }

    private record RankedItem(int itemId, int playCount) {}

    private boolean syncChart(String chartType, String periodKey) {
        // First, so a play saved from here on queues the week again instead of being missed
        jdbcTemplate.update("DELETE FROM chart_regeneration_pending WHERE period_key = ? AND chart_type = ?", periodKey, chartType);

        List<RankedItem> ranking = rank(chartType, periodKey);
        Integer chartId = findChartId(chartType, periodKey);
        // A week with plays but none from an album still gets its (empty) album chart, so runs keep counting that week
        if (ranking.isEmpty() && ("song".equals(chartType) || chartService.rankWeeklySongs(periodKey).isEmpty())) {
            if (chartId == null) {
                return false;
            }
            jdbcTemplate.update("DELETE FROM ChartEntry WHERE chart_id = ?", chartId);
            jdbcTemplate.update("DELETE FROM Chart WHERE id = ?", chartId);
            return true;
        }
        if (chartId == null) {
            LocalDate[] range = chartService.parsePeriodKeyToDateRange(periodKey);
            jdbcTemplate.update("""
                INSERT INTO Chart (chart_type, period_type, period_key, period_start_date, period_end_date, is_finalized)
                VALUES (?, 'weekly', ?, ?, ?, 1)
                """, chartType, periodKey, range[0].toString(), range[1].toString());
            chartId = findChartId(chartType, periodKey);
        } else if (storedEntries(chartType, chartId).equals(ranking)) {
            return false;
        } else {
            jdbcTemplate.update("DELETE FROM ChartEntry WHERE chart_id = ?", chartId);
        }
        jdbcTemplate.update("UPDATE Chart SET generated_date = datetime('now', 'localtime') WHERE id = ?", chartId);

        List<Object[]> rows = new ArrayList<>();
        for (RankedItem item : ranking) {
            rows.add(new Object[]{chartId, rows.size() + 1, item.itemId(), item.playCount()});
        }
        jdbcTemplate.batchUpdate("INSERT INTO ChartEntry (chart_id, position, " + chartType + "_id, play_count) VALUES (?, ?, ?, ?)", rows);
        return true;
    }

    private List<RankedItem> rank(String chartType, String periodKey) {
        boolean songs = "song".equals(chartType);
        Function<ChartEntryDTO, Integer> itemId = songs ? ChartEntryDTO::getSongId : ChartEntryDTO::getAlbumId;
        return (songs ? chartService.rankWeeklySongs(periodKey) : chartService.rankWeeklyAlbums(periodKey)).stream()
            .map(entry -> new RankedItem(itemId.apply(entry), entry.getPlayCount()))
            .toList();
    }

    private Integer findChartId(String chartType, String periodKey) {
        List<Integer> ids = jdbcTemplate.queryForList(
            "SELECT id FROM Chart WHERE chart_type = ? AND period_type = 'weekly' AND period_key = ?",
            Integer.class, chartType, periodKey);
        return ids.isEmpty() ? null : ids.getFirst();
    }

    private List<RankedItem> storedEntries(String chartType, int chartId) {
        return jdbcTemplate.query(
            "SELECT " + chartType + "_id AS item_id, play_count FROM ChartEntry WHERE chart_id = ? ORDER BY position",
            (rs, i) -> new RankedItem(rs.getInt("item_id"), rs.getInt("play_count")), chartId);
    }
}
