package library.controller;

import library.service.AppConfigService;
import library.service.PlayService;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

/** Fetch now on the Import Plays page always uses the Last.fm API key saved on the Config page. */
class FetchNowApiKeyTest {

    private final PlayService playService = mock(PlayService.class);
    private final AppConfigService configService = mock(AppConfigService.class);
    private final PlayController controller =
            new PlayController(playService, null, null, null, null, configService, null);

    @Test
    void fetchesWithTheKeySavedInConfig() throws Exception {
        saveKey("key-from-config-page");
        when(playService.fetchAndImportPlaysFromLastfm("vatito", "key-from-config-page"))
                .thenReturn(new PlayService.ImportResult(Map.of("totalProcessed", 3), List.of()));

        var response = controller.fetchFromLastfm(Map.of("account", "vatito"));

        assertThat(response.getBody()).containsEntry("success", true);
        verify(playService).fetchAndImportPlaysFromLastfm("vatito", "key-from-config-page");
    }

    @Test
    void pointsToTheConfigPageWhenNoKeyIsSaved() {
        saveKey("");

        var response = controller.fetchFromLastfm(Map.of("account", "vatito"));

        assertThat(response.getStatusCode().value()).isEqualTo(400);
        assertThat(response.getBody()).containsEntry("error", "No Last.fm API key is set. Add it on the Config page.");
        verifyNoInteractions(playService);
    }

    private void saveKey(String apiKey) {
        when(configService.getAutomationConfig())
                .thenReturn(new AppConfigService.AutomationConfig(true, "vatito", apiKey, 600, 20, 0, 23));
    }
}
