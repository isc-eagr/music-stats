package library;

import library.entity.Chart;
import library.repository.ChartEntryRepository;
import library.repository.ChartRepository;
import library.service.AppConfigService;
import library.service.ChartService;
import library.service.ItunesService;
import library.service.SongLinkService;
import library.service.SongMergeService;
import library.service.SongMergeService.MergeRequest;
import library.service.SongMergeService.MergeResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Seasonal / yearly charts a song merge knocks out of line get flagged for the banner until saved or finalized. */
class PeriodChartReviewTest {

    // Seed 2024 plays: Titi Me Pregunto (3) 5, Bidi Bidi Bom Bom (1) 3, Standalone Jam (5) 2,
    // No Me Queda Mas (2) 1, Old Hit (8) 1. Chart 5 is the 2024 yearly song chart, 4 the 2024-Spring one.
    private static final int YEARLY_SONG_CHART = 5;

    private TestDatabaseSupport db;
    private ChartRepository chartRepository;
    private ChartEntryRepository chartEntryRepository;
    private ChartService chartService;
    private SongMergeService mergeService;

    @BeforeEach
    void setUp() {
        db = TestDatabaseSupport.create();
        SongLinkService songLinkService = new SongLinkService(db.jdbcTemplate);
        songLinkService.initialize();
        chartRepository = mock(ChartRepository.class);
        chartEntryRepository = mock(ChartEntryRepository.class);
        chartService = new ChartService(chartRepository, chartEntryRepository, db.jdbcTemplate,
                mock(ItunesService.class), mock(AppConfigService.class), songLinkService);
        mergeService = new SongMergeService(db.jdbcTemplate, songLinkService, chartService);
    }

    @AfterEach
    void tearDown() {
        db.close();
    }

    @Test
    void mergeFlagsAChartThatNowHoldsTheSameSongTwice() {
        yearlySongChart(3, 1, 2);

        MergeResult result = mergeService.merge(2, new MergeRequest(1, Set.of(), null));

        assertEquals(1, result.periodChartsToReview());
        assertEquals(List.of(new ChartService.PeriodChartReview("yearly", "2024")), chartService.getPeriodChartsNeedingReview());
        assertEquals("/charts/yearly/2024", chartService.getPeriodChartsNeedingReview().getFirst().href());
    }

    @Test
    void mergeFlagsAChartWhosePlayCountOrderChanged() {
        // No Me Queda Mas (1 play) sits under Standalone Jam (2); with Bidi's 3 plays it now outplays it
        yearlySongChart(3, 5, 2);

        MergeResult result = mergeService.merge(2, new MergeRequest(1, Set.of(), null));

        assertEquals(1, result.periodChartsToReview());
        assertEquals(List.of(YEARLY_SONG_CHART), flaggedChartIds());
    }

    @Test
    void mergeFlagsAChartThatASongOutsideItNowOutplays() {
        // Old Hit gets a second 2024 play (outside Spring); merged into No Me Queda Mas it reaches 3, above Standalone Jam's 2
        db.jdbcTemplate.update("INSERT INTO Play (id, artist, album, song, play_date, song_id, account) "
                + "VALUES (99, 'Legacy Legend', NULL, 'Old Hit', '2024-07-01 10:00:00', 8, 'vatito')");
        yearlySongChart(3, 1, 5);

        MergeResult result = mergeService.merge(2, new MergeRequest(8, Set.of(), null));

        assertEquals(1, result.periodChartsToReview());
        assertEquals(List.of(YEARLY_SONG_CHART), flaggedChartIds());
    }

    @Test
    void mergeLeavesChartsThatStillLineUpAlone() {
        // Seed charts: Bidi alone on the yearly chart becomes No Me Queda Mas with 4 plays, still under Titi's 5
        MergeResult result = mergeService.merge(2, new MergeRequest(1, Set.of(), null));

        assertEquals(0, result.periodChartsToReview());
        assertTrue(chartService.getPeriodChartsNeedingReview().isEmpty());
    }

    @Test
    void savingOrFinalizingAFlaggedChartClearsIt() {
        flag(YEARLY_SONG_CHART, 4);
        Chart draft = new Chart("song", "2024", LocalDate.of(2024, 1, 1), LocalDate.of(2024, 12, 31), "yearly");
        draft.setIsFinalized(false);
        when(chartRepository.findById(YEARLY_SONG_CHART)).thenReturn(Optional.of(draft));
        when(chartRepository.findById(4)).thenReturn(Optional.of(
                new Chart("song", "2024-Spring", LocalDate.of(2024, 3, 1), LocalDate.of(2024, 5, 31), "seasonal")));
        when(chartEntryRepository.countByChartId(4)).thenReturn((long) ChartService.SEASONAL_YEARLY_SONGS_COUNT);

        chartService.saveChartEntries(YEARLY_SONG_CHART, List.of(Map.of("position", 1, "itemId", 3)), "song");
        assertEquals(List.of(4), flaggedChartIds());

        chartService.finalizeSingleChart(4, "seasonal");
        assertTrue(flaggedChartIds().isEmpty());
    }

    @Test
    void reviewListHasOnePeriodPerSeasonOrYearSeasonsFirst() {
        flag(5, 7, 4, 6);

        assertEquals(List.of(new ChartService.PeriodChartReview("seasonal", "2024-Spring"),
                        new ChartService.PeriodChartReview("yearly", "2024")),
                chartService.getPeriodChartsNeedingReview());
    }

    private void yearlySongChart(int... songIds) {
        db.jdbcTemplate.update("DELETE FROM ChartEntry WHERE chart_id = ?", YEARLY_SONG_CHART);
        for (int i = 0; i < songIds.length; i++) {
            db.jdbcTemplate.update("INSERT INTO ChartEntry (chart_id, position, song_id, album_id, play_count) VALUES (?, ?, ?, NULL, 0)",
                    YEARLY_SONG_CHART, i + 1, songIds[i]);
        }
    }

    private void flag(int... chartIds) {
        for (int chartId : chartIds) {
            db.jdbcTemplate.update("INSERT INTO period_chart_review_pending (chart_id, created_at) VALUES (?, 'now')", chartId);
        }
    }

    private List<Integer> flaggedChartIds() {
        return db.jdbcTemplate.queryForList("SELECT chart_id FROM period_chart_review_pending ORDER BY chart_id", Integer.class);
    }
}
