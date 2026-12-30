package library;

import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.junit.jupiter.api.Test;
import org.thymeleaf.spring6.util.SpringStandardExpressionUtils;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.regex.MatchResult;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

class TemplateContractTest {

    private static final Path TEMPLATES = Path.of("src/main/resources/templates");

    @Test
    void everyPageFrameUsesTheSharedPageWidth() throws IOException {
        String frame = "max-width: var(--page-max)";
        Path css = Path.of("src/main/resources/static/css");
        assertThat(Files.readString(css.resolve("global.css"), StandardCharsets.UTF_8))
                .contains("--page-max: 1800px;")
                .contains("--page-gutter: 32px;");
        for (String file : List.of("global.css", "catalog-detail.css", "config.css", "playground.css")) {
            assertThat(Files.readString(css.resolve(file), StandardCharsets.UTF_8)).as(file).contains(frame);
        }
        // The Number Ones pages use the shared .container frame and the chart overview tokens
        assertThat(read("charts/number-ones.html")).contains("class=\"container co-page n1-page\"");
        // The weekly chart and the recap pages use the shared .container frame from global.css
        assertThat(read("charts/weekly.html")).contains("class=\"container co-page wk-page\"");
        assertThat(read("charts/recap.html")).contains("class=\"container co-page wk-page rc-page\"");
        for (String page : List.of("insertPlaysForm.html", "insertPlaysResult.html", "itunesChanges.html",
                "itunesOnly.html", "unmatchedPlays.html")) {
            assertThat(read(page)).as(page).doesNotContain("padding-left: 60px");
        }
    }

    @Test
    void weeklyPreviewShowsPotentialContendersBelowTheTopTwenty() throws IOException {
        String weekly = read("charts/weekly.html");

        assertThat(weekly)
                .contains("id=\"previewContendersSection\"")
                .contains("isPreview and contenderEntries")
                .contains("Potential contenders (21-50)")
                .contains("th:each=\"entry : ${contenderEntries}\"");
    }

    @Test
    void weeklyPlaysColumnStaysOnTheMainRowOnPhones() throws IOException {
        String rows = read("fragments/weekly-chart-rows.html");

        // Only desktop-only columns carry wk-desk; Plays must not, so phones show it without expanding the row
        assertThat(rows)
                .contains("<th th:if=\"${mode != 'falloff'}\" class=\"wk-c-num\" th:attr=\"data-sort=${sortable ? 'number' : null}\">Plays</th>")
                .contains("<td th:if=\"${mode != 'falloff'}\" class=\"wk-c-num\" th:attr=\"data-sort-val=${entry.playCount != null ? entry.playCount : -1}\">");
    }

    @Test
    void weeksAtPeakSitsUnderThePeakBadgeOnPhones() throws IOException {
        // Phones hide the Wks at peak column, so the count rides on the main row instead of the run panel
        assertThat(read("fragments/weekly-chart-rows.html"))
                .contains("class=\"wk-mob wk-pk-times\"")
                .doesNotContain("data-weeks-at-peak");
        assertThat(read("charts/weekly.html")).doesNotContain("'Weeks at peak'");
        assertThat(Files.readString(Path.of("src/main/resources/static/js/chart-recap.js"), StandardCharsets.UTF_8))
                .contains("wk-mob wk-pk-times")
                .doesNotContain("units + ' at peak'");
    }

    @Test
    void chartPagesShareTheTitleRowTabsAndJumpToInsideThePeriodHeader() throws IOException {
        Document weekly = parse("charts/weekly.html");
        assertThat(weekly.select(".catalog-toolbar-heading.wk-heading .wk-preview")).hasSize(1);
        assertThat(weekly.select(".catalog-toolbar > .page-nav.wk-nav #songsToggle.page-nav-tab, .catalog-toolbar > .page-nav.wk-nav #albumsToggle.page-nav-tab")).hasSize(2);
        assertThat(weekly.select(".view-toggle, .wk-tools")).isEmpty();
        assertThat(weekly.select(".wk-weekbar .wk-week .wk-jump select")).hasSize(3);

        Document recap = parse("charts/recap.html");
        assertThat(recap.select(".wk-weekbar .wk-week .wk-jump select")).hasSize(3);
        assertThat(recap.select(".wk-tools")).isEmpty();
    }

    @Test
    void chartSongCoversFollowTheAlbumFirstRuleWithAGenericCover() throws IOException {
        // songCoverUrl: album art, then the song's own art, then nothing (the generic note shows)
        for (String template : new String[] {"fragments/weekly-chart-rows.html", "fragments/period-chart-rows.html"}) {
            assertThat(read(template))
                    .contains("<img th:if=\"${entry.songCoverUrl != null}\" th:src=\"${entry.songCoverUrl}\"")
                    .contains("th:src=\"${#strings.replace(top.songCoverUrl, '?thumbnail=true', '')}\"")
                    .contains("co-cover wk-cover cover-ph-song", "co-cover wk-cover cover-ph-album")
                    .doesNotContain("/songs/{id}/image");
        }
    }

    @Test
    void mobileDetailRowsSpanOnlyVisibleColumns() throws IOException {
        // Spanning the columns phones hide squeezes the parent rows under the fixed table layout
        for (String template : new String[] {"artists/detail.html", "albums/detail.html"}) {
            assertThat(read(template))
                    .contains("detailCell.colSpan = Array.from(mainRow.cells).filter(c => getComputedStyle(c).display !== 'none').length;")
                    .doesNotContain("detailCell.colSpan = mainRow.cells.length;");
        }
    }

    @Test
    void chartOverviewToolsMenuShowsOnPhones() throws IOException {
        assertThat(read("charts/chart-overview.html"))
                .contains("<details class=\"co-tools\" th:if")
                .doesNotContain("co-tools desktop-only");
    }

    @Test
    void hot100RefreshShowsABusyOverlayWhileItRuns() throws IOException {
        assertThat(read("charts/chart-overview.html")).contains("id=\"coBusy\"");
        assertThat(Files.readString(Path.of("src/main/resources/static/js/chart-overview-admin.js"), StandardCharsets.UTF_8))
                .contains("showBusy('Refreshing Hot 100'");
    }

    @Test
    void weeklyFallOffsHaveNoPlaysColumnOrHelperText() throws IOException {
        String weekly = read("charts/weekly.html");

        assertThat(weekly)
                .contains("head('song', 'falloff')")
                .contains("head('album', 'falloff')")
                .doesNotContain("Dropped out since");
        assertThat(Files.readString(Path.of("src/main/resources/static/js/chart-recap.js"), StandardCharsets.UTF_8))
                .doesNotContain("Dropped out since");
    }

    @Test
    void weeklyBreakdownTilesSitUnderBothSummariesWithoutAPopup() throws IOException {
        String weekly = read("charts/weekly.html");

        assertThat(weekly)
                .contains("breakdowns(${songBreakdowns})")
                .contains("breakdowns(${albumBreakdowns})")
                .doesNotContain("showGenreBreakdown")
                .doesNotContain("genreBreakdownModal");
        assertThat(read("fragments/weekly-chart-rows.html")).doesNotContain("th:fragment=\"breakdowns(list)\"");
        assertThat(read("fragments/breakdowns.html"))
                .contains("th:fragment=\"breakdowns(list)\"")
                .contains("th:each=\"s, st : ${b.shown}\"");
    }

    @Test
    void recapPageUsesTheSharedChartRunAndRecapScripts() throws IOException {
        String recap = read("charts/recap.html");

        assertThat(recap)
                .contains("window.chartRecapConfig = /*[[${recapConfig}]]*/ {};")
                .contains("@{/js/chart-run.js(v=3)}")
                .contains("@{/js/chart-recap.js}")
                .contains("id=\"recapContent\"");
    }

    @Test
    void weeklyEmptyStateSkipsChartViewInitialization() throws IOException {
        String weekly = read("charts/weekly.html");
        String initialViewFlow = functionBody(
                weekly,
                "function setWeeklyView",
                "function showSongsChart"
        );

        assertThat(initialViewFlow)
                .contains("document.getElementById('songsSection')")
                .contains("if (!songs) return;");
        assertThat(weekly.indexOf("setWeeklyView(activeWeeklyView);"))
                .isGreaterThan(-1)
                .isLessThan(weekly.indexOf("document.addEventListener('DOMContentLoaded'"));
    }

    @Test
    void unmatchedPlayMatchingRefreshesTheAutomationBannerInPlace() throws IOException {
        String navigation = read("fragments/navigation.html");
        String unmatchedPlays = read("unmatchedPlays.html");

        assertThat(navigation)
                .contains("data-banner-kind=\"unmatched\"")
                .contains("automation-banner-count")
                .contains("/plays/api/automation/unmatched-banner")
                .contains("window.refreshPlayAutomationBanner");
        assertThat(unmatchedPlays)
                .contains("window.refreshPlayAutomationBanner();")
                .contains("removeRowsByPredicate");
    }

    @Test
    void weeklyChartsHaveNoGenerateControls() throws IOException {
        assertThat(parse("fragments/navigation.html").select("[data-banner-kind=missing-weekly-chart], [data-banner-kind=stale-weekly-chart]")).isEmpty();
        for (String template : List.of("charts/weekly.html", "timeframes/list.html")) {
            assertThat(parse(template).html()).doesNotContain("/charts/generate").doesNotContain("/charts/regenerate");
        }
    }

    @Test
    void chartOverviewLibraryLinksAndMergesRefreshRowsInPlace() throws IOException {
        String admin = Files.readString(Path.of("src/main/resources/static/js/chart-overview-admin.js"), StandardCharsets.UTF_8);
        String linkFlow = functionBody(admin, "function linkLibrary", "function linkChartEntries");
        assertThat(linkFlow)
                .contains("refreshAfter(request")
                .doesNotContain("location.reload");
        String mergeFlow = functionBody(admin, "function runMerge", "if (bar) {");
        assertThat(mergeFlow)
                .contains("/misc/vatos-cuntdown/merge")
                .contains("refreshAfter(")
                .doesNotContain("location.reload");
        assertThat(admin).contains("return api().refresh();");
    }

    @Test
    void chartOverviewAutoLinkShowsTheMatchesBeforeSavingThem() throws IOException {
        assertThat(parse("charts/chart-overview.html").select("#coAutoLinkModal table.sticky-head #coAutoLinkAll")).hasSize(1);
        String admin = Files.readString(Path.of("src/main/resources/static/js/chart-overview-admin.js"), StandardCharsets.UTF_8);
        assertThat(functionBody(admin, "function findAutoLinks", "function openAutoLinks"))
                .contains("fetch(AUTO_LINK_URL)")
                .doesNotContain("post(");
        assertThat(admin).contains("refreshAfter(post(AUTO_LINK_URL, keys)");
    }

    @Test
    void chartOverviewLinkModalDoesNotCloseAfterTextSelectionDragLeavesDialog() throws IOException {
        String admin = Files.readString(Path.of("src/main/resources/static/js/chart-overview-admin.js"), StandardCharsets.UTF_8);
        assertThat(admin)
                .contains("modal.addEventListener('mousedown', event => { downOnBackdrop = event.target === modal; });")
                .contains("if (downOnBackdrop && event.target === modal) closeModal();");
    }

    @Test
    void catalogListPagesKeepCoreLayoutAnchorsInPlace() throws IOException {
        for (CatalogPage page : catalogPages()) {
            Document doc = parse(page.path());
            String html = read(page.path());

            assertThat(doc.select("#sortBySelect")).hasSize(1);
            assertThat(doc.select("#sortBySelect2")).hasSize(1);
            assertThat(doc.select("#sortBySelect3")).hasSize(1);
            assertThat(doc.select("#filterForm")).hasSize(1);
            assertThat(doc.select("#cardView")).hasSize(1);
            assertThat(doc.select("#tableView")).hasSize(1);
            assertThat(doc.select(page.tableSelector())).hasSize(1);
            assertThat(doc.select(page.cardSelector())).isNotEmpty();

            // Gender / Genre / Ethnicity / Language / Country tiles come from the shared breakdowns fragment
            assertThat(html).contains("~{fragments/breakdowns :: breakdowns(${breakdowns})}", "/css/breakdowns.css");
            assertThat(doc.select(".gender-counters-container")).isEmpty();

            assertThat(html).contains("switchView('card')");
            assertThat(html).contains("switchView('table')");
            assertThat(html).doesNotContain("switchView('graphs')", "fragments/graphs-view", "chartjs-plugin-datalabels");
            assertThat(doc.select(".page-nav #viewToggle .page-nav-tab").eachText()).containsExactly("Cards", "Table");
            assertThat(doc.select(".catalog-toolbar-heading .view-toggle, .catalog-toolbar-heading #viewToggle")).isEmpty();
            assertThat(html).describedAs("Explore graphs was retired").doesNotContain("Explore graphs", "data-graphs-source");
        }
    }

    @Test
    void filteredListPagesExposeSavedFilterControls() throws IOException {
        for (String path : filteredListPages()) {
            Document doc = parse(path);
            String html = read(path);

            assertThat(html)
                    .describedAs(path)
                    .contains("fragments/saved-filters :: saved-filters");
            Element searchRow = doc.selectFirst(".catalog-toolbar-search-row");
            assertThat(searchRow).describedAs(path).isNotNull();
            Element lastInSearchRow = searchRow.children().last();
            assertThat(lastInSearchRow.attr("th:replace"))
                    .describedAs(path + " puts saved filters at the end of the search row")
                    .contains("fragments/saved-filters :: saved-filters");
            assertThat(doc.select(".toolbar-sort-panel [th:replace*=saved-filters]"))
                    .describedAs(path + " no longer keeps saved filters in the sort row")
                    .isEmpty();
        }

        String fragment = read("fragments/saved-filters.html");
        assertThat(fragment)
                .contains("data-saved-filter-widget")
                .contains("saved-filter-list")
                .contains("saved-filter-save");

        String listUtils = Files.readString(Path.of("src/main/resources/static/js/list-utils.js"), StandardCharsets.UTF_8);
        assertThat(listUtils)
                .contains("/api/saved-filters")
                .contains("function initSavedFilters()")
                // Each saved filter is a link, so one click applies it
                .contains("link.href = window.location.pathname + (filter.query ? '?' + filter.query : '');")
                .contains("initSavedFilters();");
    }

    @Test
    void streamTogglesHideTheSvgChartsByAttribute() throws IOException {
        // An SVG element has no hidden property: setting svg.hidden does nothing, so the first chart never changes
        for (String file : List.of("timeframe-detail.js", "catalog-detail.js")) {
            String js = Files.readString(Path.of("src/main/resources/static/js", file), StandardCharsets.UTF_8);
            assertThat(js).as(file).contains("svg.toggleAttribute('hidden'").doesNotContain("svg.hidden =");
        }
    }

    @Test
    void rankByYearLegendShowsOnlyTheMarksInUse() {
        for (var ranks : Map.of(List.of(1, 3, 40, 250), List.of("#1", "#3", "Below #100"), List.of(2, 100), List.of("#2")).entrySet()) {
            assertThat(DetailTemplateSupport.render("fragments/detail-general", ".dt-year-key", Map.of("ranks", ranks.getKey()))
                    .select(".color-key > span").eachText()).isEqualTo(ranks.getValue());
        }
        assertThat(DetailTemplateSupport.render("fragments/detail-general", ".dt-year-key", Map.of("ranks", List.of(4, 100)))
                .select(".color-key")).isEmpty();
    }

    @Test
    void scriptDrawnListsHaveColorLegends() throws IOException {
        assertThat(read("charts/weekly.html")).contains("color-key wk-run-key").doesNotContain("this week is outlined");
        assertThat(read("fragments/detail-plays-tab.html")).contains("color-key dp-year-key").contains("data-dp-moves-key");
        assertThat(Files.readString(Path.of("src/main/resources/static/js/detail-plays-tab.js"), StandardCharsets.UTF_8))
                .contains("[data-dp-moves-key]").doesNotContain("dot = the other");
    }

    @Test
    void catalogToolbarUsesPillControls() throws IOException {
        Document saved = parse("fragments/saved-filters.html");
        Element savedToggle = saved.selectFirst(".saved-filters > button.saved-filters-toggle");
        assertThat(savedToggle).describedAs("saved filters collapse behind one button").isNotNull();
        assertThat(savedToggle.attr("aria-expanded")).isEqualTo("false");
        assertThat(savedToggle.attr("onclick"))
                .describedAs("inline handler so the button opens while the page is still loading")
                .isEqualTo("toggleSavedFilters(this)");
        Element savedPanel = saved.selectFirst(".saved-filters > .saved-filters-panel");
        assertThat(savedPanel).describedAs("saved filters popover").isNotNull();
        assertThat(savedPanel.hasAttr("hidden")).describedAs("popover starts closed").isTrue();
        assertThat(saved.select(".saved-filters-panel > ul.saved-filter-list")).hasSize(1);
        assertThat(saved.select(".saved-filters-panel select")).describedAs("no pick-then-apply step").isEmpty();
        assertThat(saved.select(".saved-filter-group > button.saved-filter-icon-btn.saved-filter-save[aria-label]")).hasSize(1);

        Document artists = parse("artists/list.html");
        Element scope = artists.selectFirst(".page-nav-row > #viewToggle + .page-nav-spacer + .scope-toggles");
        assertThat(scope).describedAs("Include toggles sit at the right end of the View row").isNotNull();
        assertThat(scope.select(".scope-toggle input[type=checkbox]")).extracting(Element::id)
                .containsExactly("artistIncludeMainToggle", "artistIncludeGroupsToggle", "artistIncludeFeaturedToggle");
        assertThat(artists.select(".catalog-toolbar-search-row .scope-toggles, .toggles-container")).isEmpty();

        String listUtils = Files.readString(Path.of("src/main/resources/static/js/list-utils.js"), StandardCharsets.UTF_8);
        assertThat(listUtils).contains("placeholder.textContent = 'Then by...'");
    }

    @Test
    void catalogTablesExposeStableColumnsForVisibleAndExtendedStats() throws IOException {
        assertColumns(
                "artists/list.html",
                Set.of(
                        "name", "random", "plays", "primaryPlays", "legacyPlays", "timeListened",
                        "firstListened", "lastListened", "daysListened", "weeksListened",
                        "monthsListened", "yearsListened", "age", "albumCount",
                        "avgLength", "avgPlays", "avgPlaysAlbum", "birthDate", "deathDate",
                        "songCount", "featuredOnCount", "featuredArtistCount", "soloSongCount",
                        "songsWithFeatCount", "genre", "subgenre", "ethnicity", "country", "language"
                )
        );

        assertColumns(
                "albums/list.html",
                Set.of(
                        "artistName", "name", "random", "plays", "primaryPlays", "legacyPlays", "length",
                        "timeListened", "releaseDate", "firstListened", "lastListened",
                        "daysListened", "weeksListened", "monthsListened", "yearsListened",
                        "firstFullListen", "lastFullListen", "fullAlbumPlays", "ageAtRelease", "avgLength", "avgPlays",
                        "seasonalChartPeak", "songCount", "featuredArtistCount", "soloSongCount",
                        "songsWithFeatCount", "weeklyChartPeak", "weeklyChartWeeks",
                        "weeklyChartPeakWeeks", "yearlyChartPeak", "genre", "subgenre",
                        "ethnicity", "country", "language"
                )
        );

        assertColumns(
                "songs/list.html",
                Set.of(
                        "artistName", "albumName", "name", "random", "plays", "primaryPlays", "legacyPlays",
                        "length", "timeListened", "releaseDate", "firstListened", "lastListened",
                        "daysListened", "weeksListened", "monthsListened", "yearsListened",
                        "trackNumber", "ageAtRelease", "featuredArtistCount", "seasonalChartPeak",
                        "weeklyChartPeak", "weeklyChartWeeks", "weeklyChartPeakWeeks", "trlPeak",
                        "trlDays", "trlDaysAtPeak", "vatosCuntdownPeak", "vatosCuntdownDays",
                        "vatosCuntdownDaysAtPeak", "billboardPeak", "billboardWeeks",
                        "billboardWeeksAtPeak", "yearlyChartPeak", "genre", "subgenre",
                        "ethnicity", "country", "language"
                )
        );
    }

    @Test
    void expandedCatalogCardsAndHiddenTableColumnsLoadExtendedStatsOnDemand() throws IOException {
        Document albums = parse("albums/list.html");
        Element firstFullListen = albums.selectFirst(".first-full-listen-value");
        Element fullAlbumPlays = albums.selectFirst(".full-album-plays-value");

        assertThat(firstFullListen).isNotNull();
        assertThat(firstFullListen.tagName()).isEqualTo("span");
        assertThat(firstFullListen.text()).isEqualTo("Loading");
        assertThat(firstFullListen.hasAttr("onclick")).isFalse();
        assertThat(firstFullListen.hasAttr("tabindex")).isFalse();
        assertThat(fullAlbumPlays).isNotNull();
        assertThat(fullAlbumPlays.tagName()).isEqualTo("span");
        assertThat(fullAlbumPlays.text()).isEqualTo("Loading");
        assertThat(fullAlbumPlays.hasAttr("onclick")).isFalse();
        assertThat(fullAlbumPlays.hasAttr("tabindex")).isFalse();

        String listUtils = Files.readString(
                Path.of("src/main/resources/static/js/list-utils.js"), StandardCharsets.UTF_8);
        assertThat(listUtils)
                .contains("function fetchLazyCardPage(card)")
                .contains("url.searchParams.set('perpage', '1')")
                .contains("url.searchParams.set('lazyCard', 'true')")
                .contains("url.searchParams.set('includeExtendedStats', 'true')")
                .contains("async function hydrateLazyCardDetails(card)")
                .contains("window.showCatalogLoading('Loading details...')")
                .contains("window.hideCatalogLoading()");

        String graphs = Files.readString(
                Path.of("src/main/resources/static/js/graphs.js"), StandardCharsets.UTF_8);
        assertThat(graphs)
                .contains("{ key: 'firstFullListen', label: 'First Full Listen', defaultVisible: false")
                .contains("{ key: 'fullAlbumPlays', label: 'Full Album Plays', defaultVisible: false")
                .contains("async function ensureLazyTableDetails(type, includeFullListenStats = false)")
                .contains("params.set('includeExtendedStats', 'true')")
                .contains("albumFullListenColumns.has(colKey)")
                .contains("params.set('includeFullListenStats', 'true')")
                .contains("window.showCatalogLoading?.('Loading column data...')");

        assertThat(read("artists/list.html")).contains("data-result-index=${currentPage * perPage + iterStat.index}");
        assertThat(read("albums/list.html")).contains("data-result-index=${currentPage * perPage + iterStat.index}");
        assertThat(read("songs/list.html")).contains("data-result-index=${currentPage * perPage + iterStat.index}");

        for (String controller : List.of("ArtistController.java", "AlbumController.java", "SongController.java")) {
            String source = Files.readString(
                    Path.of("src/main/java/library/controller", controller), StandardCharsets.UTF_8);
            assertThat(source)
                    .describedAs(controller + " must permit the single-record lazy-card page size")
                    .contains("int effectivePerPage = lazyCard ? 1");
        }
    }

    @Test
    void databaseBackupAndFlushHaveTheirOwnPostFormsAndFeedback() throws IOException {
        Document config = parse("config/index.html");
        Element backupForm = config.selectFirst("#databaseBackupForm");

        assertThat(backupForm).isNotNull();
        assertThat(backupForm.attr("method")).isEqualTo("post");
        assertThat(backupForm.attr("th:action")).isEqualTo("@{/config/backup}");
        assertThat(backupForm.select("#databaseBackupButton[type=submit]")).hasSize(1);
        assertThat(config.select("#configForm #databaseBackupForm")).isEmpty();
        assertThat(config.select("[role=status]").eachAttr("th:text")).contains("${databaseSuccess}");
        assertThat(config.select("[role=alert]").eachAttr("th:text")).contains("${databaseError}");
        assertThat(backupForm.text()).contains("same folder as the active database");

        Element flushForm = config.selectFirst(".cfg-panel[data-panel=database] > #databaseFlushForm");
        assertThat(flushForm).isNotNull();
        assertThat(flushForm.attr("method")).isEqualTo("post");
        assertThat(flushForm.attr("th:action")).isEqualTo("@{/config/flush}");
        assertThat(flushForm.select("#databaseFlushButton[type=submit]")).hasSize(1);
    }

    @Test
    void albumFullListenSettingsExposeTheTrackTiersAndInterruptionBudget() throws IOException {
        Document config = parse("config/index.html");
        Element allowedMissingUpTo15Tracks = config.selectFirst("#allowedMissingUpTo15Tracks");
        Element allowedInterruptions = config.selectFirst("#allowedInterruptingSongs");

        assertThat(allowedMissingUpTo15Tracks).isNotNull();
        assertThat(allowedMissingUpTo15Tracks.attr("name")).isEqualTo("allowedMissingUpTo15Tracks");
        assertThat(allowedMissingUpTo15Tracks.attr("th:value"))
                .isEqualTo("${fullListenConfig.allowedMissingUpTo15Tracks}");
        assertThat(allowedInterruptions).isNotNull();
        assertThat(allowedInterruptions.attr("name")).isEqualTo("allowedInterruptingSongs");
        assertThat(allowedInterruptions.attr("th:value"))
                .isEqualTo("${fullListenConfig.allowedInterruptingSongs}");
    }

    @Test
    void configSectionMenuOpensOnePanelPerSectionAndEverySettingBelongsToOne() throws IOException {
        Document config = parse("config/index.html");

        assertThat(config.select(".cfg-tab").eachAttr("data-tab"))
                .containsExactly("import", "listens", "display", "database");
        for (Element tab : config.select(".cfg-tab")) {
            Element panel = config.selectFirst(".cfg-panel[data-panel=" + tab.attr("data-tab") + "]");
            assertThat(panel).isNotNull();
            assertThat(panel.id()).isEqualTo(tab.attr("aria-controls"));
        }
        assertThat(config.select("#configForm input[name]"))
                .allSatisfy(input -> assertThat(input.closest(".cfg-panel")).isNotNull());
        assertThat(config.selectFirst("#databaseBackupForm").closest(".cfg-panel").attr("data-panel"))
                .isEqualTo("database");
    }

    @Test
    void artistScopeControlsAndPlayBreakdownIndicatorsStayWired() throws IOException {
        Document list = parse("artists/list.html");
        String listHtml = read("artists/list.html");

        assertThat(list.select("#artistIncludeMainToggle")).hasSize(1);
        assertThat(list.select("#artistIncludeGroupsToggle")).hasSize(1);
        assertThat(list.select("#artistIncludeFeaturedToggle")).hasSize(1);
        assertThat(listHtml).contains("/css/detail-tabs.css")
                .contains("toggleArtistScope('includeMain'")
                .contains("toggleArtistScope('includeGroups'")
                .contains("toggleArtistScope('includeFeatured'")
                .contains("name=\"includeMain\"")
                .contains("name=\"includeGroups\"")
                .contains("name=\"includeFeatured\"");

        Document detail = parse("artists/detail.html");
        String detailHtml = read("artists/detail.html");
        assertThat(detail.select(".play-breakdown-tooltip-trigger")).isEmpty();
        assertThat(listHtml).contains("showPlayBreakdown")
                .contains("th:classappend=\"${showPlayBreakdown} ? ' play-breakdown-tooltip-trigger' : ''\"");
        assertThat(detailHtml).contains("showPlayBreakdown")
                .contains("th:classappend=\"${showPlayBreakdown} ? ' play-breakdown-tooltip-trigger' : ''\"");
        // Total, primary and legacy in the sidebar plays block, three sources each
        assertThat(detail.select(".play-breakdown-tooltip-item-source")).hasSizeGreaterThanOrEqualTo(9);

        String tooltipJs = Files.readString(
                Path.of("src/main/resources/static/js/play-breakdown-tooltip.js"), StandardCharsets.UTF_8);
        assertThat(tooltipJs).contains("linked-song-tooltip-trigger")
                .contains("initializePlayBreakdownTooltips")
                .contains("data-tooltip-title")
                .contains("safeItems.length <= 1");
    }

    @Test
    void artistGeneralTabEditsInTheSidebarAndSortsOneKeyAtATime() throws IOException {
        Document detail = parse("artists/detail.html");
        String detailHtml = read("artists/detail.html");

        // Profile edits in place inside the sidebar card, with every editable field in a labelled box
        Element sidebar = detail.selectFirst("aside#artistSidebar");
        assertThat(sidebar).isNotNull();
        assertThat(sidebar.select("form#artistForm")).hasSize(1);
        for (String field : List.of("name", "genderId", "ethnicityId", "country", "genreId", "subgenreId",
                "languageId", "birthDate", "deathDate", "isBand", "organized", "tags", "groups")) {
            assertThat(sidebar.select("#artistForm .dt-fb[data-field=" + field + "]"))
                    .describedAs("field box for " + field).hasSize(1);
        }
        assertThat(sidebar.select("#btnFetchExternal")).hasSize(1);
        // Fetch, Edit and (only without plays) Delete are plain buttons, not a menu
        assertThat(sidebar.select("#profileMenu, #profileMenuBtn")).isEmpty();
        assertThat(sidebar.select(".dt-profile-actions > button")).hasSize(3);
        assertThat(sidebar.selectFirst("#deleteBtn").attr("th:if")).isEqualTo("${artistOwnPlayCount == 0}");
        assertThat(detailHtml).contains("function enterEditMode()")
                .contains("function updateProfileDirtyState()")
                .contains("saveForm.requestSubmit()");

        // Albums and songs share the single-key chip sort; no multi-sort or old table sorter
        String fragment = read("fragments/detail-general.html");
        assertThat(fragment).contains("th:fragment=\"sort-chips\"").doesNotContain("th:fragment=\"crown(");
        assertThat(detailHtml).contains("/js/detail-sort.js")
                .contains("initDetailSort('artistAlbums'")
                .contains("initDetailSort('artistSongs'")
                .doesNotContain("computeNoAlbumSummary");
        assertThat(detail.select("#artistAlbums [data-sort-container]")).hasSize(2);
        assertThat(detail.select("#artistSongs [data-sort-container]")).hasSize(1);
        // Songs sort from their column headers only (no chip row, no play bars)
        assertThat(detail.select("#artistSongs [th:replace*=sort-chips]")).isEmpty();
        assertThat(detail.select("#artistSongs .dt-mb")).isEmpty();
        assertThat(detailHtml).contains("is-medal is-gold").contains("is-medal is-silver").contains("is-medal is-bronze");

        String css = Files.readString(Path.of("src/main/resources/static/css/detail-general.css"), StandardCharsets.UTF_8);
        // th:field adds a hidden input after each checkbox, so the switch must use the general sibling selector
        assertThat(css).contains(".dt-switch input:checked ~ span").doesNotContain("input:checked + span");
        assertThat(css).contains("position: sticky").doesNotContain("content: ' changed'");
        // Unsaved changes are orange so they never read as the gold used for top ranks
        assertThat(css).contains(".dt-fb.is-changed {\n    border-color: #fb923c;");

        // Lean album cards: length on the cover, and only the sorted-by metric below the plays
        assertThat(detail.select("#artistAlbums .dt-shelf .dt-kv")).isEmpty();
        assertThat(detail.select("#artistAlbums .dt-shelf .dt-album-len")).hasSize(1);
        assertThat(detail.select("#artistAlbums .dt-shelf .dt-album-metric [data-metric]"))
                .extracting(e -> e.attr("data-metric"))
                .contains("primaryplays", "legacyplays", "releasedate", "firstlistened", "lastlistened", "lastfulllisten", "timelistened");
        assertThat(Files.readString(Path.of("src/main/resources/static/js/detail-sort.js"), StandardCharsets.UTF_8))
                .contains("root.dataset.activeSort = state.key");

        String sortJs = Files.readString(Path.of("src/main/resources/static/js/detail-sort.js"), StandardCharsets.UTF_8);
        assertThat(sortJs).contains("window.initDetailSort").contains("data-sort-pin").doesNotContain("shiftKey");

        // No #1 crowns: Chart History covers them
        assertThat(detailHtml).doesNotContain("numberOneSongs").doesNotContain("numberOneAlbums").doesNotContain("dt-crown");
    }

    @Test
    void linkedSongTooltipsUseTheSharedClientModule() throws IOException {
        for (String path : List.of("artists/detail.html", "songs/list.html")) {
            String html = read(path);
            assertThat(html)
                    .describedAs(path)
                    .contains("/js/linked-song-tooltip.js")
                    .doesNotContain("function ensureLinkedSongTooltip")
                    .doesNotContain("function initializeLinkedSongTooltips");
        }

        String tooltipJs = Files.readString(
                Path.of("src/main/resources/static/js/linked-song-tooltip.js"), StandardCharsets.UTF_8);
        assertThat(tooltipJs)
                .contains(".linked-song-tooltip-trigger.tooltip-enabled")
                .contains(".linked-song-tooltip-item-source")
                .contains("window.initializeLinkedSongTooltips = initialize")
                .contains("window.buildLinkedSongTooltipTriggerHtml")
                .contains("document.addEventListener('DOMContentLoaded'");
    }

    @Test
    void listFilterPanelsUseTheSharedFilterComponents() throws IOException {
        String listUtils = Files.readString(
                Path.of("src/main/resources/static/js/list-utils.js"), StandardCharsets.UTF_8);
        assertThat(listUtils)
                .contains("window.toggleFilters = function()")
                .contains("window.toggleFilterItem = function(header)")
                .contains("window.setTimeout(() => openFilterItemValues(filterItem), 0)")
                .contains("function refreshFilterPanelState()");
        assertThat(read("fragments/navigation.html")).contains("@{/css/catalog-filters.css");

        String sharedCss = Files.readString(
                Path.of("src/main/resources/static/css/catalog-filters.css"), StandardCharsets.UTF_8);
        for (String component : List.of(".filter-toggle[data-count]", ".filter-item.has-value", ".filter-modifiers",
                ".multi-select-display", ".filter-range", ".filter-choice", ".filter-item-switch", ".btn-apply",
                ".filter-chip")) {
            assertThat(sharedCss).as(component).contains(component);
        }
        for (String file : List.of("global.css", "mobile.css")) {
            assertThat(Files.readString(Path.of("src/main/resources/static/css", file), StandardCharsets.UTF_8))
                    .as(file)
                    .doesNotContain(".filter-item-header {")
                    .doesNotContain(".filter-modifier {")
                    .doesNotContain(".btn-apply {");
        }

        for (String path : List.of(
                "artists/list.html", "albums/list.html", "songs/list.html", "timeframes/list.html")) {
            Document page = parse(path);
            Element panel = page.getElementById("filterPanel");
            assertThat(panel).as(path).isNotNull();
            assertThat(panel.select("h3").text()).as(path).isEqualTo("Filters");
            assertThat(panel.select(".filter-item-content [style], .filter-item[style]"))
                    .as(path + " filter controls carry no inline styles").isEmpty();
            assertThat(panel.select(".filter-modifier").eachText())
                    .as(path).doesNotContain("Is Null", "Is Not Null");
            assertThat(read(path))
                    .as(path)
                    .doesNotContain("function toggleFilters()")
                    .doesNotContain("function toggleFilterItem(")
                    .doesNotContain("Edit Filter");
        }
    }

    @Test
    void primaryCatalogPaginationAndTagGlyphsUseSharedStableContracts() throws IOException {
        String listUtils = Files.readString(
                Path.of("src/main/resources/static/js/list-utils.js"), StandardCharsets.UTF_8);
        assertThat(listUtils).contains("function goToPage(pageNum)");

        for (String path : List.of(
                "artists/list.html", "albums/list.html", "songs/list.html", "timeframes/list.html")) {
            assertThat(read(path))
                    .describedAs(path)
                    .doesNotContain("function goToPage(pageNum)");
        }

        for (String path : List.of("artists/list.html", "albums/list.html", "songs/list.html")) {
            assertThat(read(path))
                    .describedAs(path)
                    .contains("class=\"filter-item-chevron\">&#9654;</span>")
                    .contains("class=\"multi-select-arrow\">&#9660;</span>")
                    .contains("data-value=${tagId}\">&times;</button>")
                    .doesNotContain("Ã")
                    .doesNotContain("â");
        }
    }

    @Test
    void detailAchievementChipsOpenFilteredCatalogTablesInsteadOfGraphs() throws IOException {
        for (String path : List.of("artists/detail.html", "albums/detail.html", "songs/detail.html")) {
            String html = read(path);
            assertThat(html)
                    .describedAs(path + " achievement chips should not open the graphs layout")
                    .doesNotContain("view='graphs'");
        }

        assertThat(read("artists/detail.html")).contains("view='table'");
        assertThat(read("albums/detail.html")).contains("view='table'");
    }

    @Test
    void songDetailShowsAlbumCoverOverSingleCoverAndRevealsSingleOnHover() throws IOException {
        Document detail = parse("songs/detail.html");
        Element albumCover = detail.getElementById("albumCoverDefault");
        assertThat(albumCover).isNotNull();
        assertThat(albumCover.attr("th:if")).isEqualTo("${songHasArt and albumHasArt}");
        assertThat(albumCover.attr("th:src")).contains("/albums/").contains("song.albumId");

        Element songImage = detail.getElementById("songImage");
        assertThat(songImage).isNotNull();
        assertThat(songImage.nextElementSibling()).isSameAs(albumCover);

        String html = read("songs/detail.html");
        assertThat(html)
                .contains(".item-image-container:hover .album-cover-default")
                .contains("albumCoverDefault.style.display = currentImageId === 0");
    }

    @Test
    void chartsNavigationUsesQuietSectionDividersInsteadOfLabels() throws IOException {
        Document navigation = parse("fragments/navigation.html");
        assertThat(navigation.select(".app-nav-dropdown-section-divider")).hasSize(5);
        assertThat(navigation.select(".app-nav-dropdown-section-label")).isEmpty();

        String css = Files.readString(
                Path.of("src/main/resources/static/css/global.css"), StandardCharsets.UTF_8);
        assertThat(css).contains(".app-nav-dropdown-section-divider")
                .contains("linear-gradient(90deg, transparent");
    }

    @Test
    void catalogPrimarySortOptionsRemainUniqueAndCoverExpectedRegressionMetrics() throws IOException {
        Map<String, Set<String>> expectedSortOptions = Map.of(
                "artists/list.html", Set.of(
                        "name", "plays", "primary_plays", "legacy_plays", "time", "first_listened",
                        "last_listened", "days_listened", "weeks_listened", "months_listened",
                        "years_listened", "songs", "albums", "featured", "featured_artist_count",
                        "solo_songs", "songs_with_features", "genre", "subgenre", "ethnicity",
                        "country", "language", "itunes_presence", "random"
                ),
                "albums/list.html", Set.of(
                        "name", "artist", "plays", "primary_plays", "legacy_plays", "album_length",
                        "time", "release_date", "first_listened", "last_listened", "days_listened",
                        "weeks_listened", "months_listened", "years_listened", "first_full_listen", "last_full_listen", "full_album_plays",
                        "song_count", "featured_artist_count", "solo_songs", "songs_with_features",
                        "weekly_chart_peak", "weekly_chart_weeks", "weekly_chart_peak_weeks",
                        "yearly_chart_peak", "genre", "subgenre", "ethnicity", "country",
                        "language", "itunes_presence", "random"
                ),
                "songs/list.html", Set.of(
                        "name", "artist", "album", "plays", "primary_plays", "legacy_plays",
                        "length", "time", "release_date", "first_listened", "last_listened",
                        "days_listened", "weeks_listened", "months_listened", "years_listened",
                        "track_number", "age_at_release", "featured_artist_count",
                        "weekly_chart_peak", "weekly_chart_weeks", "weekly_chart_peak_weeks",
                        "trl_peak", "trl_days", "trl_days_at_peak", "vatos_cuntdown_peak",
                        "vatos_cuntdown_days", "vatos_cuntdown_days_at_peak", "billboard_peak",
                        "billboard_weeks", "billboard_weeks_at_peak", "yearly_chart_peak",
                        "genre", "subgenre", "ethnicity", "country", "language", "random"
                )
        );

        for (Map.Entry<String, Set<String>> entry : expectedSortOptions.entrySet()) {
            Document doc = parse(entry.getKey());
            List<String> values = doc.select("#sortBySelect option").eachAttr("value");

            assertThat(values).doesNotHaveDuplicates();
            assertThat(values).containsAll(entry.getValue());
        }
    }

    @Test
    void songsAndAlbumsKeepFeaturedArtistPickerAndCatalogPlaySortsWired() throws IOException {
        for (String path : List.of("albums/list.html", "songs/list.html")) {
            Document doc = parse(path);
            String html = read(path);

            assertThat(doc.select("#featuredArtistChipSelect")).hasSize(1);
            assertThat(html)
                    .contains("inputName: 'featuredArtist'")
                    .contains("selectedFeaturedArtistDetails")
                    .contains("removeFilterGroup('featuredArtist')");
        }

        for (String path : List.of(
                "countries/list.html", "ethnicities/list.html", "genders/list.html", "genres/list.html",
                "languages/list.html", "subgenres/list.html", "years/list.html")) {
            String html = read(path);
            assertThat(html)
                    .contains("<option value=\"primary_plays\"")
                    .contains("<option value=\"legacy_plays\"");
        }

        String catalogTable = read("fragments/catalog-list-table.html");
        assertThat(catalogTable)
                .contains("col-th('primary', 'primary_plays'")
                .contains("col-th('legacy', 'legacy_plays'")
                .contains("data-sort-key=${sortKey}")
                .contains("item.vatitoPlayCount")
                .contains("item.robertloverPlayCount");
    }

    @Test
    void libraryGraphsAreRetiredAndCardRanksOpenTheirOwnFilteredTables() throws IOException {
        assertThat(read("playground.html")).doesNotContain("graphs", "Library graphs");
        for (String entity : List.of("artists", "albums", "songs")) {
            String html = read(entity + "/list.html");
            assertThat(html).describedAs(entity + " cards should not link to the retired Library Graphs")
                    .doesNotContain("/playground", "view='graphs'");
            for (String filter : List.of("gender", "genre", "subgenre", "ethnicity", "country", "language")) {
                assertThat(html).describedAs(entity + " card " + filter + " links open the filtered Table view")
                        .containsPattern("@\\{/" + entity + "\\(" + filter + "=\\$\\{[a-z]+\\.[A-Za-z]+\\}," + filter + "Mode='includes',view='table'\\)\\}");
            }
        }
        assertThat(TEMPLATES.resolve("fragments/graphs-view.html")).doesNotExist();
        assertThat(Path.of("src/main/resources/static/js/playground-graphs.js")).doesNotExist();
        assertThat(Path.of("src/main/resources/static/css/playground-graphs.css")).doesNotExist();
    }

    @Test
    void everyRankChipOpensAFilteredListInTableView() throws IOException {
        for (String path : List.of("artists/detail.html", "albums/detail.html", "songs/detail.html",
                "artists/list.html", "albums/list.html", "songs/list.html")) {
            List<String> chips = read(path).lines()
                    .filter(line -> line.contains(":: rank-row(") || line.contains(":: standing("))
                    .toList();
            assertThat(chips).describedAs(path + " has rank chips").isNotEmpty();
            assertThat(chips).describedAs(path + " rank chips must open a list page in Table view")
                    .allSatisfy(line -> assertThat(line).containsPattern("@\\{/(artists|albums|songs)\\(").contains("view='table'"));
        }
    }

    /** Thymeleaf refuses static calls, bean calls and anything named "param" in these attributes, and the page fails to open. */
    @Test
    void restrictedTemplateAttributesMakeNoStaticBeanOrParamAccess() throws IOException {
        Pattern attribute = Pattern.compile("th:(attr|attrappend|attrprepend|utext|replace|insert|on[a-z]+|data-[\\w-]+|aria-[\\w-]+|href|src|action)"
                + "=(?:\"([^\"]*)\"|'([^']*)')");
        Pattern expression = Pattern.compile("[$*]\\{[^}]*}");
        List<String> blocked = new ArrayList<>();
        try (Stream<Path> paths = Files.walk(TEMPLATES)) {
            for (Path path : paths.filter(file -> file.toString().endsWith(".html")).toList()) {
                Matcher attributes = attribute.matcher(Files.readString(path, StandardCharsets.UTF_8));
                while (attributes.find()) {
                    String value = attributes.group(2) != null ? attributes.group(2) : attributes.group(3);
                    // Values inside a link, @{...}, are escaped and therefore allowed; so is any text in quotes
                    if (Set.of("href", "src", "action").contains(attributes.group(1)) && value.strip().startsWith("@{")) {
                        continue;
                    }
                    expression.matcher(value).results().map(MatchResult::group)
                            .filter(found -> SpringStandardExpressionUtils.containsExternalAccess(found.replaceAll("'[^']*'", "''")))
                            .forEach(found -> blocked.add(path + ": " + found));
                }
            }
        }
        assertThat(blocked).isEmpty();
    }

    @Test
    void templatesKeepMexicoStyleDateFormattingAndFlatpickrContracts() throws IOException {
        try (Stream<Path> paths = Files.walk(TEMPLATES)) {
            List<Path> htmlFiles = paths
                    .filter(path -> path.toString().endsWith(".html"))
                    .toList();

            for (Path path : htmlFiles) {
                String html = Files.readString(path, StandardCharsets.UTF_8);
                assertThat(html)
                        .describedAs(path.toString())
                        .doesNotContain("MM/dd/yyyy", "mm/dd/yyyy", "m/d/Y", "n/j/Y");
            }
        }

        String combinedCatalogHtml = read("artists/list.html") + read("albums/list.html") + read("songs/list.html");
        assertThat(combinedCatalogHtml).contains("flatpickr");
        assertThat(combinedCatalogHtml).contains("d/m/Y");
    }

    @Test
    void catalogTablesUseHeaderMenusPinnedNamesAndATotalsRow() throws IOException {
        for (CatalogPage page : catalogPages()) {
            Document doc = parse(page.path());
            Element table = doc.selectFirst(page.tableSelector());
            assertThat(table.hasClass("catalog-table")).describedAs(page.path()).isTrue();
            List<Element> headers = table.select("thead tr").first().select("th");
            assertThat(headers.get(0).hasClass("ct-pin-rank")).describedAs(page.path()).isTrue();
            assertThat(headers.get(1).hasClass("ct-pin-cover")).describedAs(page.path()).isTrue();
            assertThat(headers.get(2).attr("data-col"))
                    .describedAs(page.path() + " puts the pinned name right after the cover")
                    .isEqualTo("name");
            assertThat(read(page.path()))
                    .contains("fragments/catalog-table-toolbar :: toolbar", "/css/catalog-table.css")
                    .doesNotContain("Shift + click");
        }

        Document toolbar = parse("fragments/catalog-table-toolbar.html");
        assertThat(toolbar.select("#ctTotalsMode button").eachAttr("data-mode")).containsExactly("sum", "avg", "median", "off");

        String graphs = Files.readString(Path.of("src/main/resources/static/js/graphs.js"), StandardCharsets.UTF_8);
        assertThat(graphs)
                .doesNotContain("shiftKey", "getGenderRowStyle", "high-plays")
                .contains("function addCatalogSortLevel(type, column)")
                .contains("function openCatalogColumnMenu(type, th)")
                .contains("function syncToolbarSortControls(type)")
                .contains("function renderCatalogTotals(type)")
                .contains("function ctRecencyCell(value)")
                .contains("function ctPeakChip(value, family, atPeak, unit)");

        Document catalogTable = parse("fragments/catalog-list-table.html");
        assertThat(catalogTable.select("tr.cl-band-row")).isEmpty();
        assertThat(catalogTable.select("tfoot")).hasSize(2);
        assertThat(read("fragments/catalog-list-table.html")).doesNotContain("Click a sortable column header");
    }

    @Test
    void artistAlbumAndSongListsOfferTheFirstNLimit() throws IOException {
        for (String path : List.of("artists/list.html", "albums/list.html", "songs/list.html")) {
            assertThat(read(path)).describedAs(path).contains("fragments/list-limit :: list-limit(${listTop})");
        }
        Document limit = parse("fragments/list-limit.html");
        assertThat(limit.select("input#listLimitInput[type=number][min=1]")).hasSize(1);
        assertThat(read("fragments/list-limit.html")).contains("applyListLimit(this.value)");
    }

    private static void assertColumns(String relativePath, Set<String> expectedColumns) throws IOException {
        Document doc = parse(relativePath);
        List<String> columns = doc.select("th[data-col]").eachAttr("data-col");
        List<String> sortColumns = doc.select("th[data-sort]").eachAttr("data-sort");

        assertThat(columns).doesNotHaveDuplicates();
        assertThat(sortColumns).doesNotHaveDuplicates();
        assertThat(columns).containsAll(expectedColumns);
        assertThat(sortColumns).containsAll(expectedColumns);
    }

    private static List<CatalogPage> catalogPages() {
        return List.of(
                new CatalogPage("artists/list.html", "artists", "#topArtistsTable", ".artist-card"),
                new CatalogPage("albums/list.html", "albums", "#topAlbumsTable", ".album-card"),
                new CatalogPage("songs/list.html", "songs", "#topSongsTable", ".song-card")
        );
    }

    private static List<String> filteredListPages() {
        return List.of(
                "artists/list.html",
                "albums/list.html",
                "songs/list.html",
                "timeframes/list.html",
                "countries/list.html",
                "ethnicities/list.html",
                "genders/list.html",
                "genres/list.html",
                "languages/list.html",
                "subgenres/list.html"
        );
    }

    @Test
    void albumAndSongProfileMenuOffersImageFetchSeparateFromDataFetch() throws IOException {
        // The photo overlay is hidden on phones, so the profile menu carries its own image fetch
        for (String[] page : List.of(new String[] {"albums/detail.html", "album"}, new String[] {"songs/detail.html", "song"})) {
            Document detail = parse(page[0]);
            Element overlayFetch = detail.selectFirst(".image-upload-overlay #btnFetchExternal");
            assertThat(overlayFetch).isNotNull();
            assertThat(overlayFetch.text()).isEqualTo("Fetch image");
            assertThat(overlayFetch.attr("onclick")).contains("'image'");

            Element menuImage = detail.selectFirst("#profileMenu #menuFetchImage");
            assertThat(menuImage).describedAs(page[0]).isNotNull();
            assertThat(menuImage.text()).startsWith("Fetch image");
            assertThat(menuImage.attr("onclick"))
                    .contains("closeProfileMenu()")
                    .contains("getElementById('btnFetchExternal'), '" + page[1] + "', 'image')");
            assertThat(detail.select("#profileMenu .dt-menu-item").eachText())
                    .anyMatch(text -> text.startsWith("Fetch external data"));
        }
    }

    private static Document parse(String relativePath) throws IOException {
        return Jsoup.parse(read(relativePath));
    }

    private static String read(String relativePath) throws IOException {
        return Files.readString(TEMPLATES.resolve(relativePath), StandardCharsets.UTF_8);
    }

    private static String functionBody(String source, String startMarker, String endMarker) {
        int start = source.indexOf(startMarker);
        int end = source.indexOf(endMarker, start);
        assertThat(start).describedAs("start marker " + startMarker).isNotNegative();
        assertThat(end).describedAs("end marker " + endMarker).isGreaterThan(start);
        return source.substring(start, end);
    }

    private record CatalogPage(String path, String entityType, String tableSelector, String cardSelector) {
    }
}
