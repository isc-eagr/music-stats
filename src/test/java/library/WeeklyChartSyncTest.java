package library;

import library.dto.ChartEntryDTO;
import library.repository.ChartEntryRepository;
import library.repository.ChartRepository;
import library.service.AppConfigService;
import library.service.ChartService;
import library.service.ItunesService;
import library.service.OverviewCacheService;
import library.service.SongLinkService;
import library.service.SongMergeService;
import library.service.SongMergeService.MergeRequest;
import library.service.WeeklyChartSyncService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.test.util.ReflectionTestUtils;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.DayOfWeek;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.temporal.TemporalAdjusters;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Weekly charts follow the plays on their own: every play or album change ends up in the stored charts. */
class WeeklyChartSyncTest {

    // Seed plays of 2024-W01: song 1 x2, song 3 x2 (both by 1 play date order), song 2 x1; albums 1 (songs 1, 2) and 2 (song 3).
    private TestDatabaseSupport db;
    private AppConfigService config;
    private SongLinkService songLinkService;
    private ChartService chartService;
    private OverviewCacheService cache;
    private WeeklyChartSyncService sync;

    @BeforeEach
    void setUp() {
        db = TestDatabaseSupport.create();
        config = mock(AppConfigService.class);
        songLinkService = new SongLinkService(db.jdbcTemplate);
        songLinkService.initialize();
        chartService = new ChartService(mock(ChartRepository.class), mock(ChartEntryRepository.class), db.jdbcTemplate,
                mock(ItunesService.class), config, songLinkService);
        cache = mock(OverviewCacheService.class);
        sync = new WeeklyChartSyncService(db.jdbcTemplate, chartService, cache,
                new DataSourceTransactionManager(db.jdbcTemplate.getDataSource()));
        sync.initialize();
    }

    @AfterEach
    void tearDown() {
        db.close();
    }

    @Test
    void dailyCheckFixesStaleChartsAndCreatesMissingOnes() {
        assertThat(sync.syncAllCharts()).isPositive();

        assertThat(chart("song", "2024-W01")).containsExactly("1:1:2", "2:3:2", "3:2:1");
        assertThat(chart("album", "2024-W01")).containsExactly("1:1:3", "2:2:2");
        assertThat(weeks("song")).contains("2024-W01", "2024-W05", "2024-W09", "2024-W14", "2024-W18");
        assertThat(weeks("album")).isEqualTo(weeks("song"));
        assertThat(queue()).isEmpty();
        verify(cache).invalidate("weekly:");

        // Everything lines up now: a second pass touches nothing
        clearInvocations(cache);
        assertThat(sync.syncAllCharts()).isZero();
        verifyNoInteractions(cache);
    }

    @Test
    void seasonalAndYearlyChartsAreNeverTouched() {
        String sql = "SELECT ce.id || ':' || ce.chart_id || ':' || ce.position FROM ChartEntry ce JOIN Chart c ON c.id = ce.chart_id WHERE c.period_type <> 'weekly' ORDER BY ce.id";
        List<String> before = db.jdbcTemplate.queryForList(sql, String.class);

        sync.syncAllCharts();

        assertThat(before).isNotEmpty();
        assertThat(db.jdbcTemplate.queryForList(sql, String.class)).isEqualTo(before);
    }

    @Test
    void importedPlaysUpdateTheirWeekOnly() {
        sync.syncAllCharts();

        play(100, "2024-01-06 10:00", 2);
        play(101, "2024-01-06 10:05", 2);
        play(102, "2024-01-06 10:10", null);

        assertThat(queue()).containsExactly("2024-W01:album", "2024-W01:song");
        sync.syncQueuedCharts();
        assertThat(chart("song", "2024-W01")).containsExactly("1:2:3", "2:1:2", "3:3:2");
        assertThat(chart("album", "2024-W01")).containsExactly("1:1:5", "2:2:2");
        assertThat(queue()).isEmpty();
    }

    @Test
    void matchingAndUnmatchingAPlayUpdatesTheChart() {
        play(100, "2024-07-02 10:00", null);
        assertThat(queue()).isEmpty();

        db.jdbcTemplate.update("UPDATE Play SET song_id = 3 WHERE id = 100");
        sync.syncQueuedCharts();
        assertThat(chart("song", "2024-W27")).containsExactly("1:3:1");

        // The week loses its only play, so its charts go away
        db.jdbcTemplate.update("UPDATE Play SET song_id = NULL WHERE id = 100");
        sync.syncQueuedCharts();
        assertThat(weeks("song")).doesNotContain("2024-W27");
        assertThat(weeks("album")).doesNotContain("2024-W27");
    }

    @Test
    void movingAPlayDateUpdatesBothWeeksAndDeletingItUpdatesItsWeek() {
        play(100, "2024-07-02 10:00", 3);
        sync.syncQueuedCharts();

        db.jdbcTemplate.update("UPDATE Play SET play_date = '2024-07-09 10:00' WHERE id = 100");
        sync.syncQueuedCharts();
        assertThat(weeks("song")).contains("2024-W28").doesNotContain("2024-W27");

        db.jdbcTemplate.update("DELETE FROM Play WHERE id = 100");
        sync.syncQueuedCharts();
        assertThat(weeks("song")).doesNotContain("2024-W28");
    }

    @Test
    void movingASongToAnotherAlbumUpdatesAlbumChartsOnly() {
        sync.syncAllCharts();

        db.jdbcTemplate.update("UPDATE Song SET album_id = 2 WHERE id = 1");

        assertThat(queue()).isNotEmpty().allMatch(row -> row.endsWith(":album"));
        sync.syncQueuedCharts();
        assertThat(chart("album", "2024-W01")).containsExactly("1:2:4", "2:1:1");
    }

    @Test
    void editsThatDoNotMoveAPlayQueueNothing() {
        db.jdbcTemplate.update("UPDATE Play SET artist = 'Renamed', song_id = song_id, play_date = play_date");
        db.jdbcTemplate.update("UPDATE Song SET album_id = album_id");

        assertThat(queue()).isEmpty();
    }

    @Test
    void weekInProgressWaitsUntilItEnds() {
        LocalDate today = LocalDate.now();
        play(100, today + " 00:00", 1);

        assertThat(sync.syncQueuedCharts()).isZero();
        assertThat(queue()).containsExactly(chartService.getCurrentWeekPeriodKey() + ":album",
                chartService.getCurrentWeekPeriodKey() + ":song");
        assertThat(weeks("song")).doesNotContain(chartService.getCurrentWeekPeriodKey());

        LocalDate lastSunday = today.with(TemporalAdjusters.previous(DayOfWeek.SUNDAY));
        play(101, lastSunday + " 23:59", 1);
        assertThat(sync.syncQueuedCharts()).isEqualTo(2);
        assertThat(queue()).hasSize(2);
    }

    @Test
    void firstDaysOfJanuaryCountInTheOldYearsLastWeek() {
        // 01/01/2006 was a Sunday; its week started on 26/12/2005
        play(100, "2006-01-01 10:00", 1);
        sync.syncQueuedCharts();

        assertThat(chart("song", "2005-W52")).containsExactly("1:1:1");
        assertThat(db.jdbcTemplate.queryForObject("SELECT period_start_date || ' ' || period_end_date || ' ' || is_finalized FROM Chart "
                + "WHERE period_key = '2005-W52' AND chart_type = 'song'", String.class)).isEqualTo("2005-12-26 2006-01-01 1");
        assertThat(weeks("song")).noneMatch(week -> week.endsWith("-W00"));
    }

    @Test
    void tiesOnPlaysAndLastPlayGoToTheOnePlayedFirstThatWeek() {
        // Song 3 (album 2) started a day before song 1 (album 1); both end on the same minute with 2 plays
        play(100, "2024-07-02 10:00", 1);
        play(101, "2024-07-01 10:00", 3);
        play(102, "2024-07-05 10:00", 1);
        play(103, "2024-07-05 10:00", 3);
        sync.syncQueuedCharts();
        assertThat(chart("song", "2024-W27")).containsExactly("1:3:2", "2:1:2");
        assertThat(chart("album", "2024-W27")).containsExactly("1:2:2", "2:1:2");

        // Same rule when linked songs are combined
        when(config.isCombineLinkedSongsEnabled()).thenReturn(true);
        assertThat(chartService.rankWeeklySongs("2024-W27")).extracting(ChartEntryDTO::getSongId).containsExactly(3, 1);
    }

    @Test
    void songsAlsoTiedOnTheFirstPlayGoByLowestId() {
        play(100, "2024-07-02 10:00", 3);
        play(101, "2024-07-02 10:00", 1);
        play(102, "2024-07-02 09:59", 5);
        sync.syncQueuedCharts();

        assertThat(chart("song", "2024-W27")).containsExactly("1:5:1", "2:1:1", "3:3:1");
    }

    @Test
    void weekWithoutAlbumPlaysKeepsAnEmptyAlbumChart() {
        db.jdbcTemplate.update("UPDATE Song SET album_id = NULL WHERE id = 3");
        play(100, "2024-07-02 10:00", 3);
        sync.syncQueuedCharts();

        assertThat(weeks("album")).contains("2024-W27");
        assertThat(chart("album", "2024-W27")).isEmpty();
        assertThat(sync.syncAllCharts()).isPositive();
        assertThat(sync.syncAllCharts()).isZero();
    }

    @Test
    void mergingSongsUpdatesTheChartsWithoutAnyFlag() {
        sync.syncAllCharts();

        new SongMergeService(db.jdbcTemplate, songLinkService, chartService).merge(2, new MergeRequest(1, Set.of(), null));
        sync.syncQueuedCharts();

        assertThat(chart("song", "2024-W01")).containsExactly("1:2:3", "2:3:2");
        assertThat(sync.syncAllCharts()).isZero();
    }

    @Test
    void combiningLinkedSongsUpdatesTheirSongCharts() {
        sync.syncAllCharts();
        songLinkService.saveLinkedSongs(1, List.of(2));
        when(config.isCombineLinkedSongsEnabled()).thenReturn(true);

        chartService.queueWeeklySongChartsForLinkedSongs();
        sync.syncQueuedCharts();

        assertThat(chart("song", "2024-W01")).hasSize(2).first().asString().startsWith("1:").endsWith(":3");
    }

    @Test
    void linkedVersionsShareOneEntryEvenWhenOnlyTheOtherOneWasPlayed() {
        db.jdbcTemplate.update("UPDATE Song SET name = 'Risk It All' WHERE id = 3");
        db.jdbcTemplate.update("UPDATE Song SET name = 'Lo Arriesgo Todo' WHERE id = 1");
        songLinkService.saveLinkedSongs(1, List.of(3));
        when(config.isCombineLinkedSongsEnabled()).thenReturn(true);

        // Only the weeks below count
        db.jdbcTemplate.update("DELETE FROM Play");
        db.jdbcTemplate.update("DELETE FROM ChartEntry");
        // Both versions the first week, only the other one the second, only the main one the third
        play(100, "2024-07-02 10:00", 3);
        play(101, "2024-07-03 10:00", 1);
        play(102, "2024-07-02 11:00", 5);
        play(103, "2024-07-04 11:00", 5);
        play(104, "2024-07-09 10:00", 1);
        play(105, "2024-07-16 10:00", 3);
        sync.syncQueuedCharts();

        assertThat(chart("song", "2024-W27")).containsExactly("1:3:2", "2:5:2");
        assertThat(chart("song", "2024-W28")).containsExactly("1:3:1");
        assertThat(chart("song", "2024-W29")).containsExactly("1:3:1");
        // Either version's page shows the shared run
        for (int version : new int[] {1, 3}) {
            assertThat(chartService.getSongWeeklyChartStats(version).getTotalWeeks()).isEqualTo(3);
            assertThat(chartService.getSongChartRun(version, "2024-W30").getWeeks()).hasSize(3).allMatch(week -> Integer.valueOf(1).equals(week.getPosition()));
        }
    }

    @Test
    void fullCheckWaitsForAQuietAppAndRunsOnceADay() {
        Instant start = Instant.now();
        sync.noteRequest();
        assertThat(sync.runFullCheckWhenQuiet(start.plus(Duration.ofMinutes(5)))).isFalse();

        Instant quiet = start.plus(Duration.ofMinutes(11));
        assertThat(sync.runFullCheckWhenQuiet(quiet)).isTrue();
        assertThat(sync.syncAllCharts()).isZero();
        assertThat(sync.runFullCheckWhenQuiet(quiet.plus(Duration.ofHours(23)))).isFalse();
        assertThat(sync.runFullCheckWhenQuiet(quiet.plus(Duration.ofHours(25)))).isTrue();
    }

    @Test
    void fullCheckRunsADayLateWhenTheAppIsNeverQuiet() {
        // A request still to come keeps the app busy the whole time
        Instant start = Instant.now();
        ReflectionTestUtils.setField(sync, "lastRequest", start.plus(Duration.ofDays(3)));
        assertThat(sync.runFullCheckWhenQuiet(start.plus(Duration.ofHours(23)))).isFalse();
        assertThat(sync.runFullCheckWhenQuiet(start.plus(Duration.ofHours(25)))).isTrue();
    }

    @Test
    void malformedPlayDatesAreSavedAndIgnored() {
        play(100, "not-a-date", 1);

        assertThat(queue()).isEmpty();
        assertThat(db.jdbcTemplate.queryForObject("SELECT COUNT(*) FROM Play WHERE id = 100", Integer.class)).isEqualTo(1);
    }

    @Test
    void schemaScriptHoldsTheSameTriggers() throws Exception {
        String script = Files.readString(Path.of("db_consolidated.sql")).replaceAll("\\s+", " ");
        List<String> triggers = db.jdbcTemplate.queryForList(
                "SELECT sql FROM sqlite_master WHERE type = 'trigger' AND name LIKE 'weekly_chart_%'", String.class);

        assertThat(triggers).hasSize(4).allSatisfy(sql ->
                assertThat(script).contains(sql.replaceFirst("CREATE TRIGGER ", "").replaceAll("\\s+", " ")));
    }

    private void play(int id, String date, Integer songId) {
        db.jdbcTemplate.update("INSERT INTO Play (id, artist, song, play_date, song_id, account) VALUES (?, 'A', 'S', ?, ?, 'vatito')",
                id, date, songId);
    }

    /** position:item:plays, in chart order. */
    private List<String> chart(String type, String periodKey) {
        return db.jdbcTemplate.queryForList("SELECT ce.position || ':' || ce." + type + "_id || ':' || ce.play_count FROM ChartEntry ce "
                + "JOIN Chart c ON c.id = ce.chart_id WHERE c.period_type = 'weekly' AND c.chart_type = ? AND c.period_key = ? ORDER BY ce.position",
                String.class, type, periodKey);
    }

    private List<String> weeks(String type) {
        return db.jdbcTemplate.queryForList("SELECT period_key FROM Chart WHERE period_type = 'weekly' AND chart_type = ? ORDER BY period_key",
                String.class, type);
    }

    private List<String> queue() {
        return db.jdbcTemplate.queryForList("SELECT period_key || ':' || chart_type FROM chart_regeneration_pending ORDER BY 1", String.class);
    }
}
