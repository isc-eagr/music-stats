package library;

import library.controller.ChartsController;
import library.controller.ChartOverviewController;
import library.controller.ChartOverviewRedirectController;
import library.dto.BillboardHot100OverviewRowDTO;
import library.dto.PcOverviewRowDTO;
import library.entity.TrlDebut;
import library.service.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import java.util.List;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;

class OverviewControllerFilteringTest {
    @ParameterizedTest
    @ValueSource(strings = {"seasonal", "yearly"})
    void retiredSeasonalAndYearlyTablesLandOnTheWall(String source) throws Exception {
        var controller = new ChartsController(mock(ChartService.class), config(), mock(BillboardHot100Service.class),
                mock(PcService.class), mock(TrlService.class));
        var mvc = MockMvcBuilders.standaloneSetup(controller).build();
        String path = "/charts/" + source + "/overview";
        // Old bookmarks of the table view (with its sorts and filters) open the Season wall on the same tab
        mvc.perform(get(path).param("view", "table").param("overviewTab", "album").param("sort", "song").param("totalChartSpan", "2"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl(path + "?overviewTab=album"));
        // The table's data and playlist export endpoints are gone
        mvc.perform(get(path + "/data")).andExpect(status().isNotFound());
        mvc.perform(get(path + "/song-export")).andExpect(status().isNotFound());
    }

    @Test
    void countdownSearchFindsRowsBeyondFirstPage() throws Exception {
        var service = mock(PcService.class);
        var other = new PcOverviewRowDTO(); other.setSongTitle("Other");
        var match = new PcOverviewRowDTO(); match.setSongTitle("Needle");
        when(service.getOverviewRows()).thenReturn(List.of(other, match));
        var mvc = overview(mock(TrlService.class), service, mock(BillboardHot100Service.class));
        mvc.perform(get("/charts/overview/data").param("chart", "cuntdown").param("q", "needle").param("page", "0"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.rows[0].title").value("Needle"))
                .andExpect(jsonPath("$.totalCount").value(1));
    }

    @Test
    void hallOfFameFilterReachesTheTrlOverview() throws Exception {
        var service = mock(TrlService.class);
        var active = new TrlDebut(); active.setSongTitle("Active");
        var retired = new TrlDebut(); retired.setSongTitle("Retired"); retired.setRetired(true);
        when(service.getAllDebuts()).thenReturn(List.of(active, retired));
        var mvc = overview(service, mock(PcService.class), mock(BillboardHot100Service.class));
        mvc.perform(get("/charts/overview/data").param("chart", "trl").param("retired", "true"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.rows[0].title").value("Retired"))
                .andExpect(jsonPath("$.rows[0].retired").value(true))
                .andExpect(jsonPath("$.totalCount").value(1));
    }

    @Test
    void billboardNamedFiltersReachTheOverviewData() throws Exception {
        var service = mock(BillboardHot100Service.class);
        var first = new BillboardHot100OverviewRowDTO();
        first.setSongTitle("First"); first.setResolvedArtistId(1); first.setWeeksOnChart(4);
        var second = new BillboardHot100OverviewRowDTO();
        second.setSongTitle("Second"); second.setResolvedArtistId(2); second.setWeeksOnChart(8);
        when(service.getAllOverviewRows()).thenReturn(List.of(first, second));
        var mvc = overview(mock(TrlService.class), mock(PcService.class), service);
        mvc.perform(get("/charts/overview/data").param("chart", "hot100").param("artist", "2"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.totalCount").value(1))
                .andExpect(jsonPath("$.rows[0].title").value("Second"));
        verify(service).getAllOverviewRows();
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({"/charts/weekly/overview,weekly", "/misc/trl,trl", "/misc/vatos-cuntdown,cuntdown",
            "/misc/pc,cuntdown", "/misc/billboard-hot-100,hot100"})
    void oldOverviewUrlsRedirectToTheSharedPage(String path, String chart) throws Exception {
        var mvc = MockMvcBuilders.standaloneSetup(new ChartOverviewRedirectController()).build();
        mvc.perform(get(path).param("overviewTab", "artist").param("q", "bad bunny").param("sort", "days"))
                .andExpect(status().is3xxRedirection())
                .andExpect(redirectedUrl("/charts/overview?chart=" + chart + "&tab=artist&q=bad%20bunny"));
    }

    private org.springframework.test.web.servlet.MockMvc overview(TrlService trl, PcService pc, BillboardHot100Service billboard) {
        var service = new ChartOverviewService(mock(ChartService.class), trl, pc, billboard, new OverviewFilterService(), new OverviewCacheService(),
                mock(org.springframework.jdbc.core.JdbcTemplate.class));
        return MockMvcBuilders.standaloneSetup(new ChartOverviewController(service, new OverviewFilterService(), config())).build();
    }

    private AppConfigService config() {
        var config = mock(AppConfigService.class);
        when(config.getWeeklyOverviewPageSize()).thenReturn(1);
        when(config.getBillboardOverviewPageSize()).thenReturn(1);
        when(config.normalizePageSize(any(), anyInt(), anyInt(), anyInt())).thenReturn(1);
        return config;
    }
}
