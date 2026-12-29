package library;

import library.service.ChartOverviewService;
import library.service.OverviewFilterService;
import org.jsoup.Jsoup;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.mock.web.MockServletContext;
import org.thymeleaf.context.WebContext;
import org.thymeleaf.spring6.SpringTemplateEngine;
import org.thymeleaf.templateresolver.ClassLoaderTemplateResolver;
import org.thymeleaf.web.servlet.JakartaServletWebApplication;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class OverviewTemplateRenderTest {
    @ParameterizedTest
    @CsvSource({"WEEKLY,song,table", "WEEKLY,album,cards", "WEEKLY,artist,leaderboard", "HOT100,song,cards", "HOT100,album,table",
            "HOT100,artist,table", "TRL,song,table", "TRL,album,table", "TRL,artist,leaderboard", "CUNTDOWN,song,table",
            "CUNTDOWN,album,cards", "CUNTDOWN,artist,leaderboard"})
    void chartOverviewRendersSwitchersFiltersAndState(ChartOverviewService.Chart chart, String tab, String view) {
        var resolver = new ClassLoaderTemplateResolver();
        resolver.setPrefix("templates/");
        resolver.setSuffix(".html");
        var engine = new SpringTemplateEngine();
        engine.setTemplateResolver(resolver);
        var servletContext = new MockServletContext();
        var request = new MockHttpServletRequest(servletContext);
        var exchange = JakartaServletWebApplication.buildApplication(servletContext)
                .buildExchange(request, new MockHttpServletResponse());
        Map<String, Object> model = new HashMap<>();
        model.put("chart", chart);
        model.put("charts", ChartOverviewService.Chart.values());
        model.put("tab", tab);
        model.put("view", view);
        model.put("includeFeatured", false);
        model.put("currentSection", "charts");
        model.put("overviewFilterFields", new OverviewFilterService().fieldsFor(chart.source(), tab));
        model.put("pageStateJson", "{\"chart\":\"" + chart.key() + "\",\"rows\":[]}");
        var document = Jsoup.parse(engine.process("charts/chart-overview", new WebContext(exchange, Locale.ENGLISH, model)));

        assertThat(document.select("#chartOverview").attr("data-chart")).isEqualTo(chart.key());
        // Page menu: row 1 holds the charts (Seasonal / Yearly last, Count featured songs only on Artists),
        // row 2 holds Show, the As view switch and the chart's own page links
        var rows = document.select(".page-nav > .page-nav-row");
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).select("a.page-nav-tab.active").text()).isEqualTo(chart.label());
        assertThat(rows.get(0).select("a.co-tone-seasonal")).extracting(link -> link.attr("href"))
                .containsExactly("/charts/seasonal/overview?overviewTab=" + tab);
        assertThat(rows.get(0).select("#coIncludeFeatured")).hasSize("artist".equals(tab) ? 1 : 0);
        assertThat(rows.get(1).select("> a.page-nav-tab.active").attr("href")).contains("tab=" + tab);
        assertThat(rows.get(1).select("#coViewToggle [data-view=" + view + "].page-nav-tab.active")).hasSize(1);
        assertThat(rows.get(1).select("a.page-nav-link").eachText()).contains("Number ones");
        // Search / filters, sort and the song tab's Tools menu share one line
        assertThat(document.select(".co-controls > #overviewFilters")).hasSize(1);
        assertThat(document.select(".co-controls > #coSort")).hasSize(1);
        assertThat(document.select(".co-controls details.co-tools [data-co-action]")).hasSize(
                !"song".equals(tab) ? 0 : chart == ChartOverviewService.Chart.TRL ? 2 : chart == ChartOverviewService.Chart.CUNTDOWN ? 3 : 0);
        // The Hot 100 has no Tools menu: its two actions are buttons on the toolbar
        assertThat(document.select("details.co-tools")).hasSize(document.select("details.co-tools [data-co-action]").isEmpty() ? 0 : 1);
        assertThat(document.select(".co-controls > button[data-co-action]")).extracting(button -> button.attr("data-co-action"))
                .containsExactlyElementsOf("song".equals(tab) && chart == ChartOverviewService.Chart.HOT100 ? List.of("import", "auto-link") : List.of());
        assertThat(document.select("#coAutoLinkModal th.co-num")).extracting(cell -> cell.text())
                .containsExactlyElementsOf(chart == ChartOverviewService.Chart.WEEKLY ? List.of()
                        : List.of(chart == ChartOverviewService.Chart.HOT100 ? "Weeks" : "Days"));
        assertThat(document.select("#overviewFilterPanel .filter-item")).hasSize(new OverviewFilterService().fieldsFor(chart.source(), tab).size());
        assertThat(document.select("script[src='/js/overview-filters.js']")).hasSize(1);
        assertThat(document.select("script[src='/js/chart-overview.js']")).hasSize(1);
        assertThat(document.select("#coSortPills")).hasSize(1);
        assertThat(document.select("#artistTopSongFilter")).hasSize(chart == ChartOverviewService.Chart.WEEKLY && "artist".equals(tab) ? 1 : 0);
        assertThat(document.select("#coPlaylist")).hasSize("song".equals(tab) ? 1 : 0);
        assertThat(document.html()).contains("window.chartOverviewState = {\"chart\":\"" + chart.key() + "\"");
    }
}
