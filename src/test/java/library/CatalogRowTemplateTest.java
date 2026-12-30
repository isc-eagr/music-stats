package library;

import library.dto.TimeframeCardDTO;
import library.dto.YearCardDTO;
import library.service.CatalogFilters;
import library.service.CatalogSliceService;
import library.service.NewVsKnown;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.junit.jupiter.api.Test;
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
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/** Renders the table rows of the Timeframe and Catalog list pages. */
class CatalogRowTemplateTest {

    /** An unfiltered list page's slice (what the list controllers put in the model without filters). */
    static final CatalogSliceService.SliceView NO_SLICE = new CatalogSliceService.SliceView(
            CatalogFilters.NONE, false, List.of(), "/genres", "", true);

    private static final List<String> OLD_EMOJIS = List.of("🎤", "💿", "🎵", "🕒",
            "⏵", "🏆", "👁", "🎸");

    @Test
    void catalogListsShowOnlyTheTable() {
        Map<String, Object> model = model("plays");
        model.put("genres", List.of());
        model.put("startIndex", 1);
        Document page = render("genres/list", "body", model);
        assertThat(page.select("#cardView, #catalogViewToggle, .lb-list")).isEmpty();
        assertThat(page.selectFirst("#tableView").hasAttr("data-catalog-list")).isTrue();
        assertThat(page.selectFirst("#tableView").attr("style")).doesNotContain("display");
    }

    @Test
    void yearTableRowsCarryTheirGenderSplitForTheGenderByYearBars() throws Exception {
        YearCardDTO year = new YearCardDTO();
        year.setYear(2016);
        year.setMalePlayCount(60);
        year.setFemalePlayCount(30);
        year.setOtherPlayCount(10);
        year.setMaleTimeListened(600L);
        year.setFemaleTimeListened(300L);
        year.setOtherTimeListened(0L);
        year.setMaleArtistCount(3);
        year.setFemaleArtistCount(2);
        year.setOtherArtistCount(1);
        year.setMaleAlbumCount(4);
        year.setFemaleAlbumCount(1);
        year.setOtherAlbumCount(0);
        year.setMaleCount(7);
        year.setFemaleCount(5);
        year.setOtherCount(2);

        Map<String, Object> model = model("plays");
        model.put("years", List.of(year));
        model.put("yearType", "listen");
        model.put("startIndex", 1);
        Element row = render("years/list", "#tableView", model).selectFirst("#tableView tr[data-year=2016]");
        // Measures in order: plays, play time, artists, albums, songs; each male, female, other.
        assertThat(row.attr("data-bars")).isEqualTo("60 30 10|600 300 0|3 2 1|4 1 0|7 5 2");
        // Release years open their Library page, listen years are plain text
        assertThat(row.selectFirst("td[data-col=name]").text()).isEqualTo("2016");
        assertThat(row.select("td[data-col=name] a")).isEmpty();
        model.put("yearType", "release");
        Element released = render("years/list", "#tableView", model).selectFirst("#tableView tr[data-year=2016]");
        assertThat(released.selectFirst("td[data-col=name] a.cl-name-link").attr("href")).isEqualTo("/library?releaseYear=2016");
        String page = new String(getClass().getResourceAsStream("/templates/years/list.html").readAllBytes(),
                java.nio.charset.StandardCharsets.UTF_8);
        assertThat(page).contains("share-history :: year-panel").contains("share-history :: year-scripts")
                .doesNotContain("share-history :: panel(");
    }

    @Test
    void weekTableRowsUseTheCatalogTableLayoutAndLinkThePeriodAndCounts() {
        TimeframeCardDTO week = new TimeframeCardDTO();
        week.setPeriodKey("2026-W45");
        week.setPeriodType("weeks");
        week.setPeriodDisplayName("Week 45, 2026");
        week.setListenedDateFrom("2026-11-02");
        week.setListenedDateTo("2026-11-08");
        week.setPlayCount(1642);
        week.setVatitoPlayCount(1600);
        week.setRobertloverPlayCount(42);
        week.setArtistCount(48);
        week.setAlbumCount(61);
        week.setSongCount(1132);
        week.setMaleArtistCount(40);
        week.setFemaleArtistCount(8);
        week.setOtherArtistCount(0);
        week.setMalePlayCount(1412);
        week.setFemalePlayCount(218);
        week.setOtherPlayCount(12);
        week.setTimeListened(137000L);
        week.setMaleTimeListened(120000L);
        week.setTimeListenedFormatted("1d 14h");
        week.setWinningGenderName("Male");
        week.setWinningGenreName("Reggaeton");
        week.setWinningCountry("Puerto Rico");
        week.setMaleDays(5);
        week.setTotalDays(7);
        week.setNewVsKnown(List.of(new NewVsKnown.Part("artists", 25.0, "25.00%", "New artists: 411 plays · 25.00%"),
                new NewVsKnown.Part("known", 75.0, "75.00%", "Songs you knew: 1,231 plays · 75.00%")));
        week.setNewVsKnownTime(List.of(new NewVsKnown.Part("known", 100.0, "100.00%", "Songs you knew: 1d 14h 3m · 100.00%")));
        week.setHasChart(true);

        TimeframeCardDTO totals = new TimeframeCardDTO();
        totals.setPlayCount(16420);
        totals.setVatitoPlayCount(16000);
        totals.setRobertloverPlayCount(420);
        totals.setArtistCount(480);
        totals.setAlbumCount(610);
        totals.setSongCount(11320);
        totals.setMalePlayCount(14120);
        totals.setFemalePlayCount(2180);
        totals.setOtherPlayCount(120);
        totals.setTimeListened(1370000L);
        totals.setTimeListenedFormatted("15d 20h");

        Map<String, Object> model = model("plays");
        model.put("timeframes", List.of(week));
        model.put("timeframeTotals", totals);
        model.put("periodType", "weeks");
        model.put("periodTypeDisplay", "Weeks");
        model.put("startIndex", 1);
        model.put("currentPage", 0);
        model.put("totalPages", 10);
        model.put("totalCount", 10L);

        Document doc = render("timeframes/list", "#tableView", model);
        // The table is the only layout: no cards, no view toggle
        assertThat(doc.select("#cardView, #tfGrid, #viewToggle")).isEmpty();
        assertThat(doc.selectFirst("#tableView").attr("style")).doesNotContain("display");

        // Same structure as the catalog tables: Show buttons, Columns button, one header row; no Primary / Legacy here
        assertThat(doc.select("table#catalogListTable.catalog-list-table.sticky-head")).hasSize(1);
        assertThat(doc.selectFirst("#catalogListTable").parent().hasClass("table-scroll")).isTrue();
        assertThat(doc.select("[data-split-measure]")).hasSize(6);
        assertThat(doc.select("#catalogColumnsBtn")).hasSize(1);
        assertThat(doc.select("#catalogListTable thead tr")).hasSize(1);
        assertThat(doc.select("thead tr.cl-head-row th").eachAttr("data-col")).containsExactly(
                "rank", "name", "chart",
                "artists", "albums", "songs", "plays", "time",
                "mcartists", "maleartist", "mcalbums", "malealbum", "mcsongs", "malesong",
                "mcplays", "maleplay", "mctime", "maletime",
                "maledays", "newknown", "wgender", "wgenre", "wethnicity", "wlanguage", "wcountry");
        assertThat(doc.selectFirst("th[data-col=mcartists]").attr("data-sort-key")).isEqualTo("maleartists");
        assertThat(doc.selectFirst("th[data-col=wgenre]").text()).startsWith("Top genre");
        assertThat(doc.select("option[value=primary_plays], option[value=legacy_plays]")).isEmpty();
        assertThat(doc.selectFirst("th[data-col=plays]").hasClass("sort-desc")).isTrue();

        Element row = doc.selectFirst("#catalogListTable tbody tr.catalog-list-row.timeframe-list-row");
        assertThat(row.attr("data-direct-url")).isEqualTo("/weeks/2026-W45");
        assertThat(row.select("td").eachAttr("data-col")).containsExactlyElementsOf(
                doc.select("thead tr.cl-head-row th").eachAttr("data-col"));
        assertThat(row.selectFirst("td[data-col=rank]").text()).isEqualTo("1");
        Element period = row.selectFirst("td[data-col=name] a.cl-name-link");
        assertThat(period.attr("href")).isEqualTo("/weeks/2026-W45");
        assertThat(period.text()).isEqualTo("Week 45, 2026");
        assertThat(row.selectFirst("td[data-col=name] .cl-split").attr("data-split-plays")).isEqualTo("1412,218,12");
        // Chart status sits right after the period; not a perfect male week, so the name does not glow
        assertThat(row.select("td[data-col=chart] a.chart-status-badge.finalized").attr("href")).isEqualTo("/charts/weekly/2026-W45");
        assertThat(period.hasClass("tf-perfect-male")).isFalse();

        // Every count opens its list for the week in a new tab: plays and time sort the songs,
        // male counts keep male artists, and Male Days opens the male days of the week
        for (String col : List.of("artists", "albums", "songs", "plays", "time",
                "mcartists", "mcalbums", "mcsongs", "mcplays", "mctime", "maledays")) {
            assertThat(row.select("td[data-col=" + col + "] > a.cl-count-link[target=_blank]")).as(col).hasSize(1);
        }
        String weekQuery = "listenedDateFrom=2026-11-02&listenedDateTo=2026-11-08&periodLabel=Week%2045,%202026";
        assertThat(row.selectFirst("td[data-col=artists] a").attr("href")).isEqualTo("/artists?" + weekQuery + "&view=table");
        assertThat(row.selectFirst("td[data-col=artists] a").text()).isEqualTo("48");
        assertThat(row.selectFirst("td[data-col=plays] a").attr("href")).startsWith("/songs?listenedDateFrom=2026-11-02&listenedDateTo=2026-11-08&periodLabel=")
                .endsWith("&sortby=plays&sortdir=desc&view=table");
        assertThat(row.selectFirst("td[data-col=mcartists] a").attr("href")).startsWith("/artists?")
                .endsWith("&gender=2&genderMode=includes&view=table");
        assertThat(row.selectFirst("td[data-col=maledays] a").attr("href"))
                .isEqualTo("/days?dateFrom=02/11/2026&dateTo=08/11/2026&winningGender=2&winningGenderMode=includes");
        assertThat(row.selectFirst("td[data-col=plays]").text()).isEqualTo("1642");
        assertThat(row.selectFirst("td[data-col=time]").attr("data-seconds")).isEqualTo("137000");
        assertThat(row.selectFirst("td[data-col=mcartists]").text()).isEqualTo("40");
        assertThat(row.selectFirst("td[data-col=maleartist]").text()).isEqualTo("83.3%");
        assertThat(row.selectFirst("td[data-col=maleartist]").hasClass("male-lean")).isTrue();
        assertThat(row.selectFirst("td[data-col=mcplays]").text()).isEqualTo("1412");
        assertThat(row.selectFirst("td[data-col=mctime]").attr("data-seconds")).isEqualTo("120000");
        assertThat(row.selectFirst("td[data-col=maledays]").text()).isEqualTo("5/7");
        // A small New vs known bar for plays and another for time, their numbers in the tooltip
        Element newKnown = row.selectFirst("td[data-col=newknown] .nk-plays .cl-nk");
        assertThat(newKnown.select("i").eachAttr("class")).containsExactly("is-artists", "is-known");
        assertThat(newKnown.select("i").eachAttr("style")).containsExactly("flex-grow: 25.0", "flex-grow: 75.0");
        assertThat(newKnown.attr("title")).isEqualTo("New artists: 411 plays · 25.00%\nSongs you knew: 1,231 plays · 75.00%");
        assertThat(row.select("td[data-col=newknown] .nk-time .cl-nk").attr("title")).isEqualTo("Songs you knew: 1d 14h 3m · 100.00%");
        assertThat(doc.select(".nk-key > span")).hasSize(3);
        assertThat(row.select(".catalog-list-chip.male").text()).isEqualTo("Male");
        assertThat(row.select(".catalog-list-chip.genre").text()).isEqualTo("Reggaeton");
        assertThat(row.select(".catalog-list-chip.country").text()).isEqualTo("Puerto Rico");
        assertNoEmoji(row);

        // Totals come from the server: every matching week, not only the loaded page. No "% of total" columns here.
        assertThat(doc.select("[data-share-of]")).isEmpty();
        Element foot = doc.selectFirst("#catalogListTable tfoot tr.cl-total-row");
        assertThat(foot.selectFirst("td[data-col=name] > span").text()).isEqualTo("Total of 10 weeks");
        assertThat(foot.selectFirst("td[data-col=plays]").text()).isEqualTo("16420");
        assertThat(foot.selectFirst("td[data-col=time]").attr("data-seconds")).isEqualTo("1370000");
        assertThat(foot.selectFirst("td[data-col=name] .cl-split").attr("data-split-plays")).isEqualTo("14120,2180,120");
        assertThat(foot.selectFirst("td[data-col=maleplay]").text()).isEqualTo("86.0%");
        assertThat(foot.select("td[data-total]")).isEmpty();
    }

    @Test
    void dayTableHasNoMaleDaysColumn() {
        Map<String, Object> model = model("plays");
        model.put("timeframes", List.of());
        model.put("periodType", "days");
        model.put("periodTypeDisplay", "Days");
        model.put("startIndex", 1);
        model.put("currentPage", 0);
        model.put("totalPages", 0);
        model.put("totalCount", 0L);

        Document doc = render("timeframes/list", "#tableView", model);
        assertThat(doc.select("thead tr.cl-head-row th[data-col=maledays]")).isEmpty();
        assertThat(doc.selectFirst("tbody tr.no-data td").attr("colspan"))
                .isEqualTo(String.valueOf(doc.select("thead tr.cl-head-row th").size()));
        assertThat(doc.select("tfoot")).isEmpty();
    }

    @Test
    void perfectMaleWeeksGlowOnTheNameAndFinishedWeeksHaveNoGenerateButton() {
        TimeframeCardDTO week = new TimeframeCardDTO();
        week.setPeriodKey("2026-W44");
        week.setPeriodType("weeks");
        week.setPeriodDisplayName("Week 44, 2026");
        week.setListenedDateFrom("2026-10-26");
        week.setListenedDateTo("2026-11-01");
        // Every share 100% male
        week.setArtistCount(4);
        week.setMaleArtistCount(4);
        week.setAlbumCount(3);
        week.setMaleAlbumCount(3);
        week.setSongCount(9);
        week.setMaleCount(9);
        week.setPlayCount(40);
        week.setMalePlayCount(40);
        week.setTimeListened(8000L);
        week.setMaleTimeListened(8000L);
        week.setTimeListenedFormatted("2h 13m");
        week.setWeekComplete(true);

        Map<String, Object> model = model("plays");
        model.put("timeframes", List.of(week));
        model.put("periodType", "weeks");
        model.put("startIndex", 1);
        model.put("currentPage", 0);
        model.put("totalPages", 1);

        Element row = render("timeframes/list", "#tableView", model).selectFirst("#catalogListTable tbody tr.timeframe-list-row");
        // Only the name glows, not the row
        assertThat(row.selectFirst("td[data-col=name] a").hasClass("tf-perfect-male")).isTrue();
        assertThat(row.hasClass("tf-perfect-male")).isFalse();
        assertThat(row.select("td[data-col=chart] button")).isEmpty();
        assertThat(row.selectFirst("td[data-col=chart] .chart-status-badge").text()).isEqualTo("No chart");

        // Months have no charts, so no Chart column
        model.put("periodType", "months");
        assertThat(render("timeframes/list", "#tableView", model).select("[data-col=chart]")).isEmpty();
    }

    @Test
    void longTimeframeListsGetAJumpToPickerShapedByThePeriod() {
        Map<String, Object> model = model("plays");
        model.put("timeframes", List.of());
        model.put("startIndex", 1);
        model.put("currentPage", 0);
        model.put("totalPages", 0);
        model.put("jumpYears", List.of("2025", "2026"));
        Map<String, List<String>> selects = Map.of(
                "days", List.of("day", "month", "year"), "weeks", List.of("day", "month", "year"),
                "months", List.of("month", "year"), "seasons", List.of("month", "year"));

        selects.forEach((type, names) -> {
            model.put("periodType", type);
            Element form = render("timeframes/list", "#timeframeJump", model).selectFirst("form#timeframeJump");
            assertThat(form.attr("action")).isEqualTo("/timeframes/jump");
            assertThat(form.selectFirst("input[name=type]").val()).isEqualTo(type);
            assertThat(form.select("select").eachAttr("name")).containsExactlyElementsOf(names);
            assertThat(form.select("select[name=year] option").eachText()).containsExactly("Year", "2025", "2026");
        });
        model.put("periodType", "seasons");
        assertThat(render("timeframes/list", "#timeframeJump", model).select("select[name=month] option").eachText())
                .containsExactly("Season", "Winter", "Spring", "Summer", "Fall");

        // Years and decades are short enough to scroll
        model.remove("jumpYears");
        model.put("periodType", "years");
        assertThat(render("timeframes/list", "#timeframeJump", model).select("form")).isEmpty();
    }

    private static void assertNoEmoji(Element row) {
        String html = row.outerHtml();
        OLD_EMOJIS.forEach(emoji -> assertThat(html).doesNotContain(emoji));
    }

    private static Map<String, Object> model(String sortBy) {
        Map<String, Object> model = new HashMap<>();
        model.put("sortBy", sortBy);
        model.put("slice", NO_SLICE);
        return model;
    }

    private static Document render(String template, String selector, Map<String, Object> model) {
        var resolver = new ClassLoaderTemplateResolver();
        resolver.setPrefix("templates/");
        resolver.setSuffix(".html");
        var engine = new SpringTemplateEngine();
        engine.setTemplateResolver(resolver);
        var servletContext = new MockServletContext();
        var exchange = JakartaServletWebApplication.buildApplication(servletContext)
                .buildExchange(new MockHttpServletRequest(servletContext), new MockHttpServletResponse());
        return Jsoup.parse(engine.process(template, Set.of(selector), new WebContext(exchange, Locale.ENGLISH, model)));
    }
}
