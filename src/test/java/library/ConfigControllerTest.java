package library;

import library.controller.ConfigController;
import library.service.AppConfigService;
import library.service.ChartService;
import library.service.DatabaseBackupService;
import library.service.DatabaseCheckpointService;
import library.service.PlayAutomationStateService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.ui.ExtendedModelMap;

import java.io.IOException;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.flash;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class ConfigControllerTest {

    private final AppConfigService configService = mock(AppConfigService.class);
    private final ChartService chartService = mock(ChartService.class);
    private final DatabaseBackupService backupService = mock(DatabaseBackupService.class);
    private final DatabaseCheckpointService checkpointService = mock(DatabaseCheckpointService.class);
    private final ConfigController controller = new ConfigController(configService,
            mock(PlayAutomationStateService.class), chartService, backupService, checkpointService);

    @Test
    void backupPostRedirectsWithSavedPathWithoutChangingConfiguration() throws Exception {
        Path backup = Path.of("C:/Music Stats DB/music-stats_2026-10-02.db");
        when(backupService.backupDatabase()).thenReturn(backup);

        MockMvcBuilders.standaloneSetup(controller).build().perform(post("/config/backup"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/config"))
                .andExpect(flash().attribute("databaseSuccess", "Database backup saved to " + backup))
                .andExpect(flash().attributeCount(1));

        verifyNoInteractions(configService, chartService);
    }

    @ParameterizedTest
    @MethodSource("backupFailures")
    void backupFailureRedirectsWithErrorInsteadOfSuccess(Exception failure) throws Exception {
        when(backupService.backupDatabase()).thenThrow(failure);
        String message = failure instanceof IllegalStateException ? failure.getMessage()
                : "Database backup failed. Check available disk space and folder write permissions, then try again. See the server log for details.";

        MockMvcBuilders.standaloneSetup(controller).build().perform(post("/config/backup"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/config"))
                .andExpect(flash().attribute("databaseError", message))
                .andExpect(flash().attributeCount(1));
    }

    @Test
    void flushTellsWhetherTheWalFileWasEmptied() throws Exception {
        when(checkpointService.flush()).thenReturn(true).thenReturn(false)
                .thenThrow(new DataAccessResourceFailureException("Disk error"));

        expectFlushMessage("databaseSuccess", "Database flushed. The -wal file is empty again.");
        expectFlushMessage("databaseError",
                "The database was in use, so the -wal file could not be emptied. Nothing was lost, try again in a moment.");
        expectFlushMessage("databaseError", "Database flush failed. See the server log for details.");

        verifyNoInteractions(configService, chartService, backupService);
    }

    private void expectFlushMessage(String attribute, String message) throws Exception {
        MockMvcBuilders.standaloneSetup(controller).build().perform(post("/config/flush"))
                .andExpect(redirectedUrl("/config"))
                .andExpect(flash().attribute(attribute, message))
                .andExpect(flash().attributeCount(1));
    }

    @Test
    void configDisplaysTheActiveDatabaseLocation() throws Exception {
        Path database = Path.of("C:/Music Stats DB/music-stats.db");
        when(backupService.getDatabasePath()).thenReturn(database);
        var model = new ExtendedModelMap();

        assertThat(controller.showConfigPage(false, model)).isEqualTo("config/index");
        assertThat(model).containsEntry("databasePath", database.toString()).doesNotContainKey("backupUnavailable");
    }

    @Test
    void unavailableBackupDoesNotPreventConfigPageFromOpening() throws Exception {
        when(backupService.getDatabasePath()).thenThrow(new SQLException("No file-backed database"));
        var model = new ExtendedModelMap();

        assertThat(controller.showConfigPage(false, model)).isEqualTo("config/index");
        assertThat(model).containsKey("backupUnavailable").doesNotContainKey("databasePath");
    }

    @Test
    void albumComebackYearsStartAtFiveAndAreSavedFromTheConfigPage() throws Exception {
        var dataSource = new SingleConnectionDataSource("jdbc:sqlite::memory:", true);
        try {
            AppConfigService service = new AppConfigService(new JdbcTemplate(dataSource), false, "vatito", 600, 20, 0, 23);
            service.initialize();
            assertThat(service.getAlbumComebackYears()).isEqualTo(5);

            var mvc = MockMvcBuilders.standaloneSetup(new ConfigController(service, mock(PlayAutomationStateService.class),
                    chartService, backupService, checkpointService)).build();
            for (int[] savedAndKept : new int[][]{{7, 7}, {0, 1}}) {
                var save = post("/config").param("albumComebackYears", String.valueOf(savedAndKept[0]));
                for (String field : List.of("automationIntervalValue", "automationImportLogLimit", "automationStartHour", "automationEndHour",
                        "allowedMissingUpTo6Tracks", "allowedMissingUpTo10Tracks", "allowedMissingUpTo15Tracks", "allowedMissingUpTo20Tracks",
                        "allowedMissingOver20Tracks", "allowedInterruptingSongs", "artistsListPageSize", "albumsListPageSize",
                        "songsListPageSize", "timeframesListPageSize", "artistDetailPlaysPageSize", "albumDetailPlaysPageSize",
                        "songDetailPlaysPageSize", "weeklyOverviewPageSize", "pcOverviewPageSize", "trlOverviewPageSize",
                        "billboardOverviewPageSize")) save.param(field, "10");
                mvc.perform(save).andExpect(redirectedUrl("/config?saved=true"));
                assertThat(service.getAlbumComebackYears()).isEqualTo(savedAndKept[1]);
            }
        } finally {
            dataSource.destroy();
        }
    }

    private static Stream<Exception> backupFailures() {
        return Stream.of(new SQLException("Database locked"), new IOException("Disk full"),
                new IllegalStateException("A database backup is already in progress. Please wait for it to finish."));
    }
}
