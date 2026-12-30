package library;

import library.controller.NumberOnesController;
import library.dto.ChartOverviewRows.SongRow;
import library.service.ChartOverviewService;
import library.service.ChartOverviewService.Chart;
import library.service.NumberOneService;
import library.service.NumberOneService.ArtistTotal;
import library.service.NumberOneService.ItemTotal;
import library.service.NumberOneService.Page;
import library.service.NumberOneService.PeriodRow;
import library.service.NumberOneService.YearTab;
import library.service.SongService;
import library.util.SongVersions;
import org.jsoup.nodes.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.ui.ExtendedModelMap;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** The seeded catalog stores Selena under gender 2 and Bad Bunny under gender 1, which the app reads as male and female. */
class NumberOneServiceTest {

    private TestDatabaseSupport db;
    private ChartOverviewService overview;
    private SongService songs;
    private NumberOneService service;

    @BeforeEach
    void setUp() {
        db = TestDatabaseSupport.create();
        overview = mock(ChartOverviewService.class);
        songs = mock(SongService.class);
        when(songs.songVersions()).thenReturn(SongVersions.SEPARATE);
        service = new NumberOneService(db.jdbcTemplate, overview, songs);
    }

    @AfterEach
    void tearDown() {
        db.close();
    }

    /** After the seeded Titi (01/01) and Bidi (08/01): two more Selena songs in a row, a missing week, then Bad Bunny. */
    private void addWeeklySongs() {
        addWeek(11, "2024-W03", "2024-01-15", 1, 20);
        addWeek(12, "2024-W04", "2024-01-22", 2, 15);
        addWeek(13, "2024-W05", "2024-01-29", 1, 14);
        addWeek(14, "2024-W07", "2024-02-12", 1, 13);
        addWeek(15, "2024-W08", "2024-02-19", 4, 12); // Ojitos Lindos counts under the other gender
        addWeek(16, "2024-W09", "2024-02-26", 3, 11);
        addWeek(17, "2025-W01", "2024-12-30", 3, 10);
        addWeek(18, "2025-W02", "2025-01-06", 3, 9);
    }

    private void addWeek(int id, String key, String start, int songId, int plays) {
        db.jdbcTemplate.update("INSERT INTO Chart (id, chart_type, period_type, period_key, period_start_date) VALUES (?, 'song', 'weekly', ?, ?)",
                id, key, start);
        db.jdbcTemplate.update("INSERT INTO ChartEntry (id, chart_id, position, song_id, play_count) VALUES (?, ?, 1, ?, ?)",
                100 + id, id, songId, plays);
    }

    @Test
    void consecutiveWeeksOfTheSameSongOrArtistShareOneCell() {
        addWeeklySongs();
        Page page = service.page(Chart.WEEKLY, "song", "2024");

        assertThat(page.rows()).extracting(PeriodRow::dateDisplay).containsExactly("30/12/2024", "26/02/2024", "19/02/2024",
                "12/02/2024", "29/01/2024", "22/01/2024", "15/01/2024", "08/01/2024", "01/01/2024");
        // Bidi covers 15/01 and 08/01 together; 29/01 is not joined to 12/02 because a week is missing in between
        assertThat(page.rows()).extracting(PeriodRow::itemSpan).containsExactly(1, 1, 1, 1, 1, 1, 2, 0, 1);
        // Selena covers four weeks across two songs; Bad Bunny's two weeks differ in gender, so they stay apart
        assertThat(page.rows()).extracting(PeriodRow::artistSpan).containsExactly(1, 1, 1, 1, 4, 0, 0, 0, 1);
    }

    @Test
    void numbersCountEveryDifferentSongAndGoldMarksTheFirstTime() {
        addWeeklySongs();
        List<PeriodRow> rows = service.page(Chart.WEEKLY, "song", "2024").rows();

        assertThat(rows).extracting(PeriodRow::number).containsExactly(1, 1, 4, 2, 2, 3, 2, 2, 1);
        assertThat(rows).filteredOn(row -> row.itemSpan() > 0).extracting(PeriodRow::goldNumber)
                .containsExactly(false, false, true, false, false, true, true, true);
        assertThat(rows.getFirst().total()).isEqualTo(3);
        assertThat(rows.getFirst().allTimeTotal()).isEqualTo(4);
        assertThat(rows.get(6).plays()).isEqualTo(20);
        assertThat(rows.get(6).href()).isEqualTo("/charts/weekly/2024-W03");
        // A song already counted in an earlier year keeps its number and is never gold again
        PeriodRow next = service.page(Chart.WEEKLY, "song", "2025").rows().getFirst();
        assertThat(next.number()).isEqualTo(1);
        assertThat(next.goldNumber()).isFalse();
    }

    @Test
    void yearsCountTheirOwnWeeksByGender() {
        addWeeklySongs();
        Page page = service.page(Chart.WEEKLY, "song", "2024");

        assertThat(page.years()).extracting(YearTab::year).containsExactly(null, "2025", "2024");
        assertThat(page.years()).extracting(YearTab::periods).containsExactly(10, 1, 9);
        assertThat(page.current().male()).isEqualTo(6);
        assertThat(page.current().female()).isEqualTo(3);
        assertThat(page.current().other()).isZero();
        assertThat(page.previous()).isNull();
        assertThat(page.next().href()).isEqualTo("/charts/weekly/number-ones?year=2025");
        assertThat(service.page(Chart.WEEKLY, "song", "1999").year()).isNull();
    }

    @Test
    void allTimeRanksArtistsAndSongsByTheirWeeksAtNumberOne() {
        addWeeklySongs();
        Page page = service.page(Chart.WEEKLY, "song", null);

        assertThat(page.rows()).isEmpty();
        assertThat(page.artists()).extracting(ArtistTotal::name).containsExactly("Bad Bunny", "Selena");
        assertThat(page.artists()).extracting(ArtistTotal::rank).containsExactly(1, 1);
        assertThat(page.artists()).extracting(ArtistTotal::total).containsExactly(5, 5);
        assertThat(page.artists()).extracting(ArtistTotal::items).containsExactly(2, 2);
        assertThat(page.maleArtists()).isEqualTo(1);
        // Equal weeks share the rank and the most played goes first
        assertThat(page.items()).extracting(item -> item.display().title())
                .containsExactly("Titi Me Pregunto", "Bidi Bidi Bom Bom", "No Me Queda Mas", "Ojitos Lindos");
        assertThat(page.items()).extracting(ItemTotal::rank).containsExactly(1, 1, 3, 3);
        assertThat(page.items().getFirst().plays()).isEqualTo(5);
        assertThat(page.items().getFirst().firstDisplay()).isEqualTo("01/01/2024");
        assertThat(page.items().getFirst().lastDisplay()).isEqualTo("06/01/2025");
        assertThat(page.items().get(1).display().link()).isEqualTo("/songs/1");
    }

    @Test
    void mostPlayedOfTheYearAddsUpLinkedVersions() {
        addWeeklySongs();
        assertThat(service.page(Chart.WEEKLY, "song", "2024").rows()).filteredOn(PeriodRow::mostPlayed)
                .extracting(row -> row.display().title()).containsOnly("Titi Me Pregunto").hasSize(3);

        when(songs.songVersions()).thenReturn(new SongVersions(Map.of(1, 1, 2, 1, 5, 1)));
        assertThat(service.page(Chart.WEEKLY, "song", "2024").rows()).filteredOn(PeriodRow::mostPlayed)
                .extracting(row -> row.display().title()).containsOnly("Bidi Bidi Bom Bom", "No Me Queda Mas");
    }

    @Test
    void weeklyAlbumsLinkToTheAlbumAndItsChart() {
        Page page = service.page(Chart.WEEKLY, "album", "2024");

        PeriodRow row = page.rows().getFirst();
        assertThat(row.display().title()).isEqualTo("Amor Prohibido");
        assertThat(row.display().link()).isEqualTo("/albums/1");
        assertThat(row.href()).isEqualTo("/charts/weekly/2024-W01?view=albums");
        assertThat(row.mostPlayed()).isFalse(); // Un Verano Sin Ti has more plays that year
        assertThat(page.current().href()).isEqualTo("/charts/weekly/number-ones?type=album&year=2024");
        // Only the weekly chart has albums
        assertThat(NumberOneService.pageHref(Chart.TRL, "album", null)).isEqualTo("/charts/trl/number-ones");
    }

    @Test
    void hot100TakesNamesAndGenderFromTheOverviewRowsAndKeepsUnlinkedEntries() {
        seedHot100();
        Page page = service.page(Chart.HOT100, "song", "2024");

        // The seeded catalog adds an earlier #1 (Titi Me Pregunto) after these three
        assertThat(page.rows()).extracting(row -> row.display().title())
                .startsWith("Bidi Bidi Bom Bom", "Unlinked Hit", "Unlinked Hit", "Bidi Bidi Bom Bom", "Bidi Bidi Bom Bom");
        assertThat(page.rows()).extracting(PeriodRow::itemSpan).startsWith(1, 2, 0, 2, 0);
        PeriodRow bidi = page.rows().getFirst();
        assertThat(bidi.total()).isEqualTo(3);
        assertThat(bidi.plays()).isNull();
        assertThat(bidi.mostPlayed()).isFalse();
        assertThat(bidi.href()).isEqualTo("/misc/billboard-hot-100/recaps?date=2024-05-04");
        assertThat(bidi.display().gender()).isEqualTo("female");
        assertThat(bidi.display().coverUrl()).isEqualTo("/albums/1/image?thumbnail=true");
        assertThat(page.rows().get(1).display().link()).isNull();
        assertThat(page.rows().get(1).display().gender()).isNull();

        assertThat(service.page(Chart.HOT100, "song", null).items())
                .filteredOn(item -> item.display().title().equals("Unlinked Hit"))
                .singleElement().satisfies(item -> assertThat(item.plays()).isNull());
    }

    @Test
    void trlFollowsItsDebutsAndCuntdownSkipsCloseCalls() {
        db.jdbcTemplate.update("""
                INSERT INTO trl_chart_entry (id, debut_id, chart_date, position, artist_name, song_title)
                VALUES (11, 1, '2024-01-02', 1, 'Selena', 'Bidi'), (12, 2, '2024-01-02', 1, 'Bad Bunny', 'Titi'),
                       (13, 1, '2024-01-05', 1, 'Selena', 'Bidi'), (14, 2, '2024-01-08', 1, 'Bad Bunny', 'Titi')
                """);
        when(overview.songRows(any(), any())).thenReturn(List.of(
                songRow("1", 1, "Bidi Bidi Bom Bom", "Selena", "female", null)));

        // The weekend does not split the days, and the second #1 on 02/01 is ignored
        Page trl = service.page(Chart.TRL, "song", "2024");
        assertThat(trl.rows()).extracting(row -> row.display().title())
                .containsExactly("Titi", "Bidi Bidi Bom Bom", "Bidi Bidi Bom Bom", "Bidi Bidi Bom Bom");
        assertThat(trl.rows()).extracting(PeriodRow::itemSpan).containsExactly(1, 3, 0, 0);
        assertThat(trl.rows().getFirst().href()).isEqualTo("/misc/trl/recaps?date=2024-01-08");

        Page cuntdown = service.page(Chart.CUNTDOWN, "song", "2024");
        assertThat(cuntdown.rows()).extracting(PeriodRow::dateDisplay).containsExactly("02/01/2024", "01/01/2024");
        assertThat(cuntdown.rows()).extracting(PeriodRow::itemSpan).containsExactly(2, 0);
        assertThat(cuntdown.rows().getFirst().href()).isEqualTo("/misc/vatos-cuntdown/recaps?date=2024-01-02");
    }

    @Test
    void theWeeklyPageShowsMergedCellsAndPlays() {
        addWeeklySongs();
        Document page = render("weekly", "song", "2024");

        assertThat(page.select("h2").text()).isEqualTo("2024");
        assertThat(page.select(".n1-summary").text()).isEqualTo("6 of 9 weeks male, 4 different songs, 2 artists");
        assertThat(page.select(".n1-year.is-on").text()).isEqualTo("2024");
        assertThat(page.select("table.sticky-head")).hasSize(3);
        assertThat(page.select("[data-table=periods] thead th").eachText())
                .containsExactly("Week of", "Plays", "No.", "Song", "Artist", "Weeks 2024", "Weeks all time");
        assertThat(page.select("[data-list=periods] .color-key > span").eachText()).containsExactly("1 First time at #1", "1 Been there before");
        var rows = page.select("[data-table=periods] tbody tr");
        assertThat(rows).hasSize(9);
        // No., song, weeks in 2024 and weeks all time cover both weeks; the row below keeps them hidden
        assertThat(rows.get(6).select("td[data-merge=item][rowspan=2]")).hasSize(4);
        assertThat(rows.get(7).select("td[data-merge=item][hidden]")).hasSize(4);
        assertThat(rows.get(4).select("td[data-merge=artist]").attr("rowspan")).isEqualTo("4");
        assertThat(rows.get(8).select("td[rowspan], td[hidden]")).isEmpty();
        assertThat(page.select("[data-table=periods] .n1-most").eachText()).containsOnly("Most played of 2024");
        assertThat(page.text()).doesNotContainIgnoringCase("run");
    }

    @Test
    void theOtherChartsUseTheirOwnUnitsAndHavePlaysOnlyInTheAllTimeTotals() {
        seedHot100();
        Document hot100 = render("hot100", "song", "2024");
        assertThat(hot100.select(".n1-summary").text()).contains("weeks male").contains("mixed or unknown");
        assertThat(hot100.select("[data-table=periods] [data-sort=plays]")).isEmpty();
        assertThat(hot100.select("[data-table=periods] tr:contains(Unlinked Hit) a[href^=/songs], [data-table=artists] tr:contains(Someone) img")).isEmpty();
        assertThat(render("hot100", "song", null).select("[data-table=items] tr:contains(Unlinked Hit) td").get(4).text()).isEqualTo("-");

        for (String chart : List.of("trl", "cuntdown")) {
            Document days = render(chart, "song", "2024");
            assertThat(days.select("[data-table=periods] thead th").eachText()).as(chart)
                    .containsExactly("Day", "No.", "Song", "Artist", "Days 2024", "Days all time");
            Document allTime = render(chart, "song", null);
            assertThat(allTime.select("h2").text()).as(chart).isEqualTo("All time");
            assertThat(allTime.select("[data-table=periods]")).as(chart).isEmpty();
            assertThat(allTime.select("[data-table=items] thead th").eachText()).as(chart)
                    .containsExactly("#", "Song", "Artist", "Days at #1", "Total plays", "First #1", "Latest #1");
        }
    }

    private Document render(String chart, String type, String year) {
        ExtendedModelMap model = new ExtendedModelMap();
        String view = new NumberOnesController(service).numberOnes(
                new MockHttpServletRequest("GET", "/charts/" + chart + "/number-ones"), type, year, model);
        return DetailTemplateSupport.render(view, "#numberOnes", model);
    }

    private void seedHot100() {
        db.jdbcTemplate.update("""
                INSERT INTO billboard_hot100_entry (id, chart_date, position, artist_name, song_title, peak_position, weeks_on_chart, song_id)
                VALUES (101, '2024-04-06', 1, 'SELENA', 'Bidi Bidi Bom Bom', 1, 1, 1),
                       (102, '2024-04-13', 1, 'Selena', 'Bidi Bidi Bom Bom', 1, 2, 1),
                       (103, '2024-04-20', 1, 'Someone New', 'Unlinked Hit', 1, 1, NULL),
                       (104, '2024-04-27', 1, 'someone new', 'unlinked hit', 1, 2, NULL),
                       (105, '2024-05-04', 1, 'Selena', 'Bidi Bidi Bom Bom', 1, 3, 1)
                """);
        when(overview.songRows(eq(Chart.HOT100), any())).thenReturn(List.of(
                songRow("1", 1, "Bidi Bidi Bom Bom", "Selena", "female", "/albums/1/image?thumbnail=true")));
    }

    private static SongRow songRow(String runKey, Integer songId, String title, String artist, String gender, String cover) {
        return new SongRow(runKey, songId, null, 1, title, artist, null, gender, songId != null, cover,
                1, null, 1, 1, 1, null, null, null, null, null, null, new int[]{1, 0, 0}, false, null, null);
    }
}
