package library;

import library.entity.Chart;
import library.repository.ChartEntryRepository;
import library.repository.ChartRepository;
import library.service.AppConfigService;
import library.service.ChartService;
import library.service.ItunesService;
import library.service.SongLinkService;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Weekly charts flagged after a song merge stay on the app banner until they are regenerated. */
class ChartRegenerationPendingTest {

    private static ChartService chartService(TestDatabaseSupport db, ChartRepository chartRepository) {
        return new ChartService(chartRepository, mock(ChartEntryRepository.class), db.jdbcTemplate,
                mock(ItunesService.class), mock(AppConfigService.class), mock(SongLinkService.class));
    }

    private static void flag(TestDatabaseSupport db, String periodKey, String chartType) {
        db.jdbcTemplate.update("INSERT INTO chart_regeneration_pending (period_key, chart_type, created_at) VALUES (?, ?, 'now')",
                periodKey, chartType);
    }

    @Test
    void regeneratingAWeekClearsBothOfItsFlagsAndLeavesOtherWeeks() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            ChartRepository chartRepository = mock(ChartRepository.class);
            Chart chart = new Chart("song", "2024-W01", LocalDate.of(2024, 1, 1), LocalDate.of(2024, 1, 7));
            chart.setId(1);
            when(chartRepository.findByChartTypeAndPeriodKey(anyString(), anyString())).thenReturn(Optional.of(chart));
            when(chartRepository.save(any(Chart.class))).thenAnswer(invocation -> invocation.getArgument(0));
            ChartService service = chartService(db, chartRepository);
            flag(db, "2024-W01", "song");
            flag(db, "2024-W01", "album");
            flag(db, "2024-W02", "song");

            service.generateWeeklyCharts("2024-W01");

            assertThat(service.getWeeksPendingRegeneration()).containsExactly("2024-W02");
        }
    }

    @Test
    void flaggedWeeksWithoutAStoredChartAreNotShown() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            ChartService service = chartService(db, mock(ChartRepository.class));
            flag(db, "2024-W02", "song");
            flag(db, "2030-W10", "song");
            flag(db, "2024-W01", "album");

            assertThat(service.getWeeksPendingRegeneration()).isEqualTo(List.of("2024-W01", "2024-W02"));
        }
    }

    @Test
    void unchangedChartsAreNotFlagged() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            ChartService service = chartService(db, mock(ChartRepository.class));
            // Store 2024-W01 exactly as the plays rank it
            db.jdbcTemplate.update("DELETE FROM ChartEntry WHERE chart_id IN (1, 3)");
            db.jdbcTemplate.update("""
                    INSERT INTO ChartEntry (chart_id, position, song_id, album_id, play_count)
                    VALUES (1, 1, 1, NULL, 2), (1, 2, 3, NULL, 2), (1, 3, 2, NULL, 1),
                           (3, 1, NULL, 1, 3), (3, 2, NULL, 2, 2)
                    """);

            assertThat(service.flagStaleWeeklyCharts(List.of("2024-W01"))).isZero();
            assertThat(service.getWeeksPendingRegeneration()).isEmpty();
        }
    }
}
