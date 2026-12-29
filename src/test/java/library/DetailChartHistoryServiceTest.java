package library;

import library.dto.ChartHistoryDTO;
import library.dto.ChartHistoryViewDTO;
import library.dto.ChartHistoryViewDTO.BoardCell;
import library.dto.ChartHistoryViewDTO.BoardColumn;
import library.dto.ChartHistoryViewDTO.BoardRow;
import library.dto.ChartHistoryViewDTO.BoardStat;
import library.dto.ChartHistoryViewDTO.CalendarCell;
import library.dto.ChartHistoryViewDTO.CalendarGrid;
import library.dto.ChartHistoryViewDTO.HitCard;
import library.dto.ChartHistoryViewDTO.HitSection;
import library.service.DetailChartHistoryService;
import library.util.ChartAggregationUtils;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.mock.web.MockServletContext;
import org.thymeleaf.context.WebContext;
import org.thymeleaf.spring6.SpringTemplateEngine;
import org.thymeleaf.templateresolver.ClassLoaderTemplateResolver;
import org.thymeleaf.templateresolver.StringTemplateResolver;
import org.thymeleaf.web.servlet.JakartaServletWebApplication;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class DetailChartHistoryServiceTest {

    private final DetailChartHistoryService service = new DetailChartHistoryService();

    @Test
    void artistScoreboardAndSectionsCoverEveryChart() {
        ChartHistoryViewDTO view = artistView();

        // Charts across, songs and albums down, each with its own best peak
        assertThat(view.board().columns()).extracting(BoardColumn::key)
                .containsExactly("weekly", "seasonal", "yearly", "bb", "pc", "trl");
        // Each column carries its own chart colour, as on the Charts pages
        assertThat(view.board().columns()).extracting(BoardColumn::tone)
                .containsExactly("weekly", "seasonal", "yearly", "bb", "pc", "trl");
        assertThat(view.board().rows()).extracting(BoardRow::label).containsExactly("Songs", "Albums");
        BoardRow songs = view.board().rows().get(0);
        BoardCell weekly = songs.cells().get(0);
        assertThat(weekly.key()).isEqualTo("weekly-songs");
        assertThat(weekly.target()).isEqualTo("weekly");
        assertThat(weekly.view()).isEqualTo("songs");
        assertThat(weekly.bestPeak()).isEqualTo(1);
        // Only the songs' weeks at #1 (Titi), the album's own #1 run sits on the Albums row
        assertThat(peak(weekly)).isEqualTo("1 song · 4 weeks");
        assertThat(weekly.peakLabel()).isEqualTo("1 song peaked at #1, 4 weeks there in total");
        assertThat(meta(weekly)).isEqualTo("3 songs · 58 weeks");
        BoardCell seasonal = songs.cells().get(1);
        assertThat(seasonal.target()).isEqualTo("calendar");
        assertThat(peak(seasonal)).isEqualTo("1 song · 1 season");
        assertThat(meta(seasonal)).isEqualTo("3 songs · 2 seasons");
        // A single placement names its period instead of counting to one
        assertThat(meta(songs.cells().get(2))).isEqualTo("1 song · 2022");
        BoardCell trl = songs.cells().get(5);
        assertThat(trl.bestPeak()).isEqualTo(6);
        assertThat(peak(trl)).isEqualTo("1 song · 2 days");
        assertThat(meta(trl)).isEqualTo("1 song · 8 days");

        BoardRow albums = view.board().rows().get(1);
        assertThat(peak(albums.cells().get(0))).isEqualTo("1 album · 9 weeks");
        assertThat(meta(albums.cells().get(0))).isEqualTo("1 album · 42 weeks");
        assertThat(albums.cells()).extracting(c -> c.isCharted() ? c.key() : c.emptyLabel())
                .containsExactly("weekly-albums", "Not charted", "Not charted", "No album chart", "No album chart", "No album chart");
        assertThat(view.board().first().key()).isEqualTo("weekly-songs");
        assertThat(view.firstTarget()).isEqualTo("weekly");

        HitSection weeklySection = view.sections().get(0);
        assertThat(weeklySection.hasBoth()).isTrue();
        // Sorted by peak, then weeks at peak, then weeks
        assertThat(weeklySection.songs()).extracting(HitCard::name).containsExactly("Titi", "Safaera", "Vete");
        HitCard titi = weeklySection.songs().get(0);
        assertThat(titi.runUrl()).isEqualTo("/charts/song/10/run");
        assertThat(titi.debutHref()).isEqualTo("/charts/weekly/2022-W19");
        // Album art first, the song's own art when the album's fails to load
        assertThat(titi.coverUrl()).isEqualTo("/albums/5/image?thumbnail=true");
        assertThat(titi.fallbackUrl()).isEqualTo("/songs/10/image?thumbnail=true");
        HitCard safaera = weeklySection.songs().get(1);
        assertThat(safaera.sub()).isEqualTo("feat. on Cardi B");
        assertThat(safaera.subHref()).isEqualTo("/artists/77");
        assertThat(safaera.coverUrl()).isEqualTo("/albums/6/image?thumbnail=true");
        assertThat(weeklySection.albums()).extracting(HitCard::runUrl).containsExactly("/charts/album/5/run");

        HitSection bb = view.sections().get(1);
        assertThat(bb.key()).isEqualTo("bb");
        assertThat(bb.songScale()).isEqualTo(100);
        HitCard bbCard = bb.songs().get(0);
        assertThat(bbCard.debutLabel()).isEqualTo("13-Apr-2018");
        assertThat(bbCard.debutHref()).isEqualTo("/misc/billboard-hot-100/recaps?date=2018-04-13");
        assertThat(bbCard.total()).isEqualTo(32);
        assertThat(bbCard.atPeak()).isEqualTo(1);
        // Featured song from the toggle-scoped query is labelled like the weekly cards
        assertThat(bbCard.sub()).isEqualTo("feat. on Cardi B");
        assertThat(bbCard.subHref()).isEqualTo("/artists/77");
        // Release date from the query's release_date column, shown like the weekly cards; none when missing
        assertThat(bbCard.releaseLabel()).isEqualTo("06-Apr-2018");
        assertThat(view.sections().get(2).songs().get(0).releaseLabel()).isNull();
        assertThat(view.sections().get(2).songs().get(0).sub()).isNull();
        assertThat(view.sections().get(2).unit()).isEqualTo("days");
        assertThat(view.sections().get(2).songs().get(0).total()).isEqualTo(46);
    }

    @Test
    void seasonalCellCountsEachSongOnceAndEverySeason() {
        List<Map<String, Object>> repeats = List.of(
                placement("songId", 10, "songName", "Titi", "2022-Summer", 3),
                placement("songId", 10, "songName", "Titi", "2022-Fall", 9),
                placement("songId", 10, "songName", "Titi", "2023-Winter", 1));
        ChartHistoryViewDTO repeated = service.forArtist(1, List.of(), List.of(), repeats, List.of(), List.of(), List.of(),
                List.of(), List.of(), List.of());

        // Only the Seasonal column and the Songs row: nothing else charted
        assertThat(repeated.board().columns()).extracting(BoardColumn::key).containsExactly("seasonal");
        assertThat(repeated.board().rows()).extracting(BoardRow::label).containsExactly("Songs");
        BoardCell seasonal = repeated.board().first();
        assertThat(seasonal.bestPeak()).isEqualTo(1);
        assertThat(peak(seasonal)).isEqualTo("1 song · 1 season");
        assertThat(meta(seasonal)).isEqualTo("1 song · 3 seasons");
        assertThat(repeated.firstTarget()).isEqualTo("calendar");
    }

    @Test
    void peakLineCountsEveryItemAtTheBestPeakAndAddsUpTheirTime() {
        ChartHistoryViewDTO view = service.forArtist(1,
                List.of(weekly(10, "Titi", "song", 1, 31, 4), weekly(11, "Safaera", "song", 1, 19, 2), weekly(12, "Vete", "song", 3, 8, 5)),
                List.of(),
                List.of(placement("songId", 10, "songName", "Titi", "2022-Summer", 2),
                        placement("songId", 10, "songName", "Titi", "2022-Fall", 2),
                        placement("songId", 11, "songName", "Safaera", "2020-Spring", 2),
                        placement("songId", 12, "songName", "Vete", "2020-Spring", 9)),
                List.of(), List.of(), List.of(), List.of(), List.of(), List.of());

        // Vete's weeks at #3 stay out of the #1 total
        BoardCell weekly = view.board().rows().get(0).cells().get(0);
        assertThat(meta(weekly)).isEqualTo("3 songs · 58 weeks");
        assertThat(peak(weekly)).isEqualTo("2 songs · 6 weeks");
        assertThat(weekly.peakLabel()).isEqualTo("2 songs peaked at #1, 6 weeks there in total");
        // Titi was #2 in two seasons but counts as one song; Safaera adds the third season
        BoardCell seasonal = view.board().rows().get(0).cells().get(1);
        assertThat(seasonal.bestPeak()).isEqualTo(2);
        assertThat(meta(seasonal)).isEqualTo("3 songs · 3 seasons");
        assertThat(peak(seasonal)).isEqualTo("2 songs · 3 seasons");
    }

    @Test
    void artistSongScopeFollowsMainGroupsAndFeaturedToggles() {
        var mainOnly = ChartAggregationUtils.artistSongScope("s", List.of(5), null);
        assertThat(mainOnly.where()).isEqualTo("s.artist_id IN (?)");
        assertThat(mainOnly.featuredFlag()).isEqualTo("0");
        assertThat(mainOnly.params()).containsExactly(5);

        var all = ChartAggregationUtils.artistSongScope("s", List.of(5, 9), 5);
        assertThat(all.where()).contains("s.artist_id IN (?,?) OR s.id IN (SELECT sfa.song_id FROM SongFeaturedArtist sfa");
        assertThat(all.featuredFlag()).startsWith("CASE WHEN s.artist_id IN (?,?)");
        assertThat(all.params()).containsExactly(5, 9, 5, 9, 5);

        var featuredOnly = ChartAggregationUtils.artistSongScope("s", List.of(), 5);
        assertThat(featuredOnly.featuredFlag()).isEqualTo("1");
        assertThat(featuredOnly.params()).containsExactly(5);

        assertThat(ChartAggregationUtils.artistSongScope("s", List.of(), null)).isNull();
    }

    @Test
    void artistSongScopeSelectsTheRightSongs() {
        var ds = new org.springframework.jdbc.datasource.SingleConnectionDataSource("jdbc:sqlite::memory:", true);
        try {
            var jdbc = new org.springframework.jdbc.core.JdbcTemplate(ds);
            jdbc.execute("CREATE TABLE Song (id INTEGER PRIMARY KEY, artist_id INTEGER)");
            jdbc.execute("CREATE TABLE SongFeaturedArtist (song_id INTEGER, artist_id INTEGER)");
            jdbc.execute("INSERT INTO Song VALUES (1, 5), (2, 9), (3, 7), (4, 8)");
            jdbc.execute("INSERT INTO SongFeaturedArtist VALUES (3, 5)");
            var scope = ChartAggregationUtils.artistSongScope("s", List.of(5, 9), 5);
            List<Map<String, Object>> rows = jdbc.queryForList(
                    "SELECT s.id, " + scope.featuredFlag() + " AS featured_on FROM Song s WHERE " + scope.where() + " ORDER BY s.id",
                    scope.params().toArray());
            assertThat(rows).extracting(r -> r.get("id") + ":" + r.get("featured_on")).containsExactly("1:0", "2:0", "3:1");
        } finally {
            ds.destroy();
        }
    }

    @Test
    void calendarPlacesSeasonsAndYearEndsAndFillsGapYears() {
        ChartHistoryViewDTO view = artistView();
        CalendarGrid songs = view.calendar().songs();

        assertThat(songs.years()).extracting(y -> y.year()).containsExactly(2020, 2021, 2022);
        assertThat(songs.years().get(1).cells()).allMatch(c -> !c.isCharted());
        CalendarCell summer2022 = songs.years().get(2).cells().get(2);
        assertThat(summer2022.label()).isEqualTo("Summer 2022");
        assertThat(summer2022.chartHref()).isEqualTo("/charts/seasonal/2022-Summer");
        assertThat(summer2022.items()).extracting(i -> i.name() + "#" + i.position()).containsExactly("Titi#1", "Vete#12");
        assertThat(summer2022.band()).isEqualTo("one");
        assertThat(summer2022.more()).isEqualTo(1);
        CalendarCell yearEnd = songs.years().get(2).cells().get(4);
        assertThat(yearEnd.kind()).isEqualTo("year");
        assertThat(yearEnd.chartHref()).isEqualTo("/charts/yearly/2022");
        assertThat(songs.years().get(0).cells().get(1).items().get(0).note()).isEqualTo("feat. on Cardi B");

        // Two cells hold a #1 (Summer and year-end 2022); the later one is selected
        assertThat(songs.numberOnes()).isEqualTo(2);
        assertThat(songs.seasonsCharted()).isEqualTo(2);
        assertThat(songs.selectedId()).isEqualTo(yearEnd.id());
        assertThat(view.calendar().albums()).isNull();
        assertThat(view.calendar().firstView()).isEqualTo("songs");
    }

    @Test
    void songPageUsesItsOwnStatsAndPlacements() {
        Map<String, Object> bbStats = Map.of("weeksOnChart", 40, "peakPosition", 4, "weeksAtPeak", 2,
                "debutDate", "2022-05-21", "peakDate", "2022-07-02");
        ChartHistoryViewDTO view = service.forSong(10, "Titi", 5, "13-May-2022", List.of(weekly(10, "Titi", "song", 1, 31, 4)),
                List.of(Map.of("position", 3, "periodKey", "2022-Spring")), List.of(), bbStats, null, null);

        assertThat(view.board().columns()).extracting(BoardColumn::key).containsExactly("weekly", "seasonal", "bb");
        // One row; no "1 song" counts, only the time on the chart, and the one season by name
        assertThat(view.board().rows()).extracting(BoardRow::label).containsExactly("This song");
        assertThat(view.board().rows().get(0).cells()).extracting(DetailChartHistoryServiceTest::meta)
                .containsExactly("31 weeks on chart", "Spring 2022", "40 weeks on chart");
        assertThat(view.board().rows().get(0).cells()).extracting(DetailChartHistoryServiceTest::peak)
                .containsExactly("4 weeks", "", "2 weeks");
        assertThat(view.board().rows().get(0).cells().get(2).peakLabel()).isEqualTo("Peaked at #4, 2 weeks there in total");
        HitCard card = view.sections().get(1).songs().get(0);
        assertThat(card.name()).isEqualTo("Titi");
        assertThat(card.peak()).isEqualTo(4);
        assertThat(card.total()).isEqualTo(40);
        assertThat(card.runUrl()).isEqualTo("/charts/bb/song/10/run");
        assertThat(card.peakLabel()).isEqualTo("02-Jul-2022");
        // The Hot 100 card carries the song's release date like the weekly one
        assertThat(card.releaseLabel()).isEqualTo("13-May-2022");
        CalendarCell spring = view.calendar().songs().years().get(0).cells().get(1);
        assertThat(spring.best().name()).isEqualTo("Titi");
        assertThat(spring.best().href()).isEqualTo("/songs/10");
        assertThat(view.calendar().songs().selectedId()).isEqualTo(spring.id());
    }

    @Test
    void albumPageSkipsUnchartedSongsAndLabelsTracks() {
        Map<String, Object> charted = new HashMap<>();
        charted.put("id", 21);
        charted.put("name", "Moscow Mule");
        charted.put("trackNumber", 1);
        charted.put("releaseDate", "13-May-2022");
        // (both present in the row; neither should reach the card)
        charted.put("charted", true);
        charted.put("peakPosition", 7);
        charted.put("totalWeeks", 14);
        charted.put("weeksAtPeak", 1);
        charted.put("debutWeek", "2022-W19");
        charted.put("debutDate", "13/05/2022");
        Map<String, Object> uncharted = new HashMap<>();
        uncharted.put("id", 22);
        uncharted.put("name", "Neverita");
        uncharted.put("charted", false);

        ChartHistoryViewDTO view = service.forAlbum(5, "UVST", List.of(weekly(5, "UVST", "album", 1, 42, 9)),
                List.of(charted, uncharted), List.of(), List.of(Map.of("position", 1, "periodKey", "2022")),
                List.of(), List.of(), List.of(), List.of(), List.of());

        HitSection weeklySection = view.sections().get(0);
        assertThat(weeklySection.songs()).extracting(HitCard::name).containsExactly("Moscow Mule");
        // No track number (or the album's shared release date) under the song name on the album page
        assertThat(weeklySection.songs().get(0).sub()).isNull();
        assertThat(weeklySection.songs().get(0).releaseLabel()).isNull();
        assertThat(weeklySection.songs().get(0).coverUrl()).isEqualTo("/albums/5/image?thumbnail=true");
        assertThat(weeklySection.songs().get(0).fallbackUrl()).isEqualTo("/songs/21/image?thumbnail=true");
        assertThat(view.calendar().albums().years().get(0).cells().get(4).best().name()).isEqualTo("UVST");
        assertThat(view.calendar().songs()).isNull();
        assertThat(view.calendar().firstView()).isEqualTo("albums");

        // The album's own charts first, then how its songs charted
        assertThat(view.board().columns()).extracting(BoardColumn::key).containsExactly("weekly", "yearly");
        assertThat(view.board().rows()).extracting(BoardRow::label).containsExactly("This album", "Its songs");
        assertThat(view.board().rows().get(0).cells()).extracting(DetailChartHistoryServiceTest::meta)
                .containsExactly("42 weeks on chart", "2022");
        assertThat(view.board().rows().get(1).cells()).extracting(c -> c.isCharted() ? meta(c) : c.emptyLabel())
                .containsExactly("1 song · 14 weeks", "Not charted");
        assertThat(view.board().first().key()).isEqualTo("weekly-albums");
    }

    @Test
    void nothingChartedGivesAnEmptyView() {
        ChartHistoryViewDTO view = service.forSong(1, "Song", null, null, List.of(), List.of(), List.of(), null, null, null);
        assertThat(view.isEmpty()).isTrue();
        assertThat(view.board().rows()).isEmpty();
        assertThat(view.calendar().isPresent()).isFalse();
    }

    @Test
    void tabFragmentRendersTilesSectionsAndCalendar() {
        Document doc = renderTab(artistView());

        assertThat(doc.select(".chh-board-cell")).hasSize(7);
        assertThat(doc.select(".chh-board-empty")).hasSize(5);
        assertThat(doc.select(".chh-board-cell.is-active").attr("data-chh-key")).isEqualTo("weekly-songs");
        assertThat(doc.select(".chh-board-cell.is-active").attr("data-chh-target")).isEqualTo("weekly");
        assertThat(doc.select("[data-chh-section=weekly]").hasAttr("hidden")).isFalse();
        assertThat(doc.select("[data-chh-section=bb]").hasAttr("hidden")).isTrue();
        assertThat(doc.select("[data-chh-section=calendar]").hasAttr("hidden")).isTrue();
        // The scoreboard opens the tab; the old "Where they peaked" spread is gone
        assertThat(doc.select(".chh > .chh-board:first-child")).hasSize(1);
        assertThat(doc.select(".chh-spread")).isEmpty();
        assertThat(doc.text()).doesNotContain("Where they peaked");
        assertThat(doc.select("[data-chh-section=weekly] .chh-grid[data-chh-view=songs] .chh-hit")).hasSize(3);
        assertThat(doc.select("[data-chh-section=weekly] .chh-grid[data-chh-view=albums]").hasAttr("hidden")).isTrue();
        assertThat(doc.select(".chh-hit").first().attr("data-run-url")).isEqualTo("/charts/song/10/run");
        assertThat(doc.select(".chh-hit").first().attr("data-scale")).isEqualTo("20");
        assertThat(doc.select(".chh-hit .chh-num.is-one")).isNotEmpty();
        // Debut and first peak date both on the card, the peak linked to its chart and gold at #1
        var bbDates = doc.select("[data-chh-section=bb] .chh-hit-dates").first();
        assertThat(bbDates.select(".chh-hit-debut").text()).isEqualTo("Debut 13-Apr-2018");
        assertThat(bbDates.select("a.chh-hit-peakdate.is-one").text()).isEqualTo("Peak 13-Apr-2018");
        assertThat(bbDates.select("a.chh-hit-peakdate").attr("href")).isEqualTo("/misc/billboard-hot-100/recaps?date=2018-04-13");
        assertThat(doc.select(".chh-run[aria-haspopup=dialog]")).isNotEmpty();
        // Peak with its ×weeks badge, and the weeks on chart as a headline number
        var titiCard = doc.select("[data-chh-section=weekly] .chh-hit").first();
        assertThat(titiCard.select(".chh-peak-line .chh-times.is-one").text()).isEqualTo("×4");
        assertThat(titiCard.select(".chh-times").attr("title")).isEqualTo("4 weeks at #1");
        assertThat(titiCard.select(".chh-hit-total").text()).isEqualTo("31 weeks on chart");
        // The release date sits with the debut and peak dates, not under the name; no iTunes badge on the card
        assertThat(titiCard.select(".chh-hit-dates.has-release > *")).extracting(e -> e.text())
                .containsExactly("Released 06-May-2022", "Debut 14-May-2022", "Peak 21-May-2022");
        assertThat(titiCard.select(".chh-hit-sub")).isEmpty();
        assertThat(titiCard.select(".itunes-badge")).isEmpty();
        assertThat(titiCard.select(".chh-hit-title.is-wrap .chh-hit-name").attr("title")).isEqualTo("Titi");
        // A featured song keeps its "feat. on" line; a card without a release date keeps two date lines
        var safaeraCard = doc.select("[data-chh-section=weekly] .chh-hit").get(1);
        assertThat(safaeraCard.select(".chh-hit-sub").text()).isEqualTo("feat. on Cardi B");
        assertThat(safaeraCard.select(".chh-hit-dates.has-release")).isEmpty();
        assertThat(doc.select("[data-chh-section=pc] .chh-hit-total").first().text()).isEqualTo("46 days on chart");
        // Scoreboard: the count leads with the time on the chart beside it, the peak line under them
        var weeklyCell = doc.select(".chh-board-cell[data-chh-key=weekly-songs]").first();
        assertThat(weeklyCell.children()).extracting(e -> e.text())
                .containsExactly("3 songs · 58 weeks", "Peak #1 1 song · 4 weeks");
        assertThat(weeklyCell.select(".chh-board-lead b").text()).isEqualTo("3");
        assertThat(weeklyCell.select(".chh-board-pos.is-one").text()).isEqualTo("Peak #1");
        assertThat(weeklyCell.select(".chh-board-peak").attr("title")).isEqualTo("1 song peaked at #1, 4 weeks there in total");
        assertThat(weeklyCell.attr("data-chh-row")).isEqualTo("songs");
        assertThat(doc.select(".chh-board-cell[data-chh-key=weekly-albums]").attr("data-chh-row")).isEqualTo("albums");
        assertThat(doc.select(".chh-board-cell[data-chh-key=yearly-songs]").text()).isEqualTo("1 song · 2022 Peak #1 1 song · 1 year");
        assertThat(doc.select(".chh-board-rl")).extracting(e -> e.text()).containsExactly("Songs", "Albums");
        assertThat(doc.select(".chh-board-ch")).extracting(e -> e.text())
                .containsExactly("Weekly", "Seasonal", "Yearly", "Hot 100", "Vato's Cuntdown", "TRL");
        assertThat(doc.select(".chh-board-grid").attr("style")).isEqualTo("--chh-board-cols:6");
        assertThat(doc.select(".chh-run-boxes")).isEmpty();
        assertThat(doc.select(".chh-cal-cell[data-chh-cell]")).hasSize(3);
        assertThat(doc.select(".chh-cal-cell.is-selected")).hasSize(1);
        assertThat(doc.select(".chh-period:not([hidden])")).hasSize(1);
        assertThat(doc.select(".chh-period:not([hidden]) .chh-period-label").text()).isEqualTo("2022 year-end");
        assertThat(doc.text()).doesNotContain("has not charted");
    }

    @Test
    void cardGridStaysInTheNormalLayoutFlow() throws Exception {
        // The card grid once picked up the modal guide lines' absolute positioning through a shared class name
        String css = java.nio.file.Files.readString(java.nio.file.Path.of("src/main/resources/static/css/detail-chart-history.css"));
        var rule = java.util.regex.Pattern.compile("(?m)^\\s*([^{}@/]+)\\{([^}]*)\\}");
        var matcher = rule.matcher(css);
        int gridRules = 0;
        while (matcher.find()) {
            for (String selector : matcher.group(1).split(",")) {
                if (selector.trim().matches("\\.chh-grid(\\s.*)?") || selector.trim().equals(".chh-grid")) {
                    if (selector.trim().equals(".chh-grid")) gridRules++;
                    assertThat(matcher.group(2)).as(selector.trim()).doesNotContain("position").doesNotContain("absolute");
                }
            }
        }
        assertThat(gridRules).isPositive();
        String js = java.nio.file.Files.readString(java.nio.file.Path.of("src/main/resources/static/js/detail-chart-history.js"));
        assertThat(js).doesNotContain("'chh-grid");
    }

    @Test
    void tabFragmentShowsTheEmptyState() {
        ChartHistoryViewDTO empty = service.forSong(1, "Song", null, null, List.of(), List.of(), List.of(), null, null, null);
        Document doc = renderTab(empty);
        assertThat(doc.select(".chh-empty").text()).isEqualTo("This artist has not charted.");
        assertThat(doc.select(".chh-board")).isEmpty();
    }

    // ── Fixtures ──

    /** A cell's top line as it reads on the page: "3 songs · 58 weeks", "Winter 2024", "1 song · 2022". */
    private static String meta(BoardCell cell) {
        return line(cell.headline(), cell.total());
    }

    /** A cell's peak line without the position: "2 songs · 6 weeks". */
    private static String peak(BoardCell cell) {
        return line(cell.peakItems(), cell.peakTime());
    }

    private static String line(BoardStat... stats) {
        return String.join(" · ", Arrays.stream(stats).filter(Objects::nonNull)
                .map(s -> (s.before() + " " + s.value() + " " + s.after()).trim()).toList());
    }

    private ChartHistoryViewDTO artistView() {
        ChartHistoryDTO titi = weekly(10, "Titi", "song", 1, 31, 4);
        titi.setHasImage(true);
        titi.setReleaseDate("06-May-2022");
        titi.setDebutDate("14-May-2022");
        titi.setPeakDate("21-May-2022");
        titi.setPeakWeek("2022-W20");
        titi.setAlbumId(5);
        titi.setDebutWeek("2022-W19");
        ChartHistoryDTO safaera = weekly(11, "Safaera", "song", 2, 19, 2);
        safaera.setAlbumId(6);
        safaera.setFeaturedOn(true);
        safaera.setSourceArtistId(77);
        safaera.setSourceArtistName("Cardi B");
        ChartHistoryDTO vete = weekly(12, "Vete", "song", 12, 8, 1);
        ChartHistoryDTO album = weekly(5, "UVST", "album", 1, 42, 9);

        List<Map<String, Object>> seasonalSongs = List.of(
                placement("songId", 10, "songName", "Titi", "2022-Summer", 1),
                placement("songId", 12, "songName", "Vete", "2022-Summer", 12),
                featured(placement("songId", 11, "songName", "Safaera", "2020-Spring", 4)));
        List<Map<String, Object>> yearlySongs = List.of(placement("songId", 10, "songName", "Titi", "2022", 1));

        Map<String, Object> featuredBb = recap(10, "I Like It", 1, 32, 1, "2018-04-13", "weeks_on_chart", "weeks_at_peak");
        featuredBb.put("owner_id", 77);
        featuredBb.put("owner_name", "Cardi B");
        featuredBb.put("featured_on", 1);
        featuredBb.put("release_date", "2018-04-06");
        return service.forArtist(196, new ArrayList<>(List.of(vete, titi, safaera)), List.of(album),
                seasonalSongs, yearlySongs, List.of(), List.of(),
                List.of(featuredBb),
                List.of(recap(10, "Titi", 1, 46, 9, "2022-05-20", "days_on_countdown", "days_at_peak")),
                List.of(recap(13, "MIA", 6, 8, 2, "2018-10-20", "days_on_countdown", "days_at_peak")));
    }

    private static ChartHistoryDTO weekly(int id, String name, String type, int peak, int weeks, int atPeak) {
        return new ChartHistoryDTO(id, name, "Bad Bunny", peak, atPeak, weeks, type);
    }

    private static Map<String, Object> placement(String idKey, int id, String nameKey, String name, String periodKey, int position) {
        Map<String, Object> m = new HashMap<>();
        m.put(idKey, id);
        m.put(nameKey, name);
        m.put("periodKey", periodKey);
        m.put("position", position);
        return m;
    }

    private static Map<String, Object> featured(Map<String, Object> m) {
        m.put("featuredOn", true);
        m.put("sourceArtistName", "Cardi B");
        return m;
    }

    private static Map<String, Object> recap(int songId, String name, int peak, int total, int atPeak, String debut,
                                             String totalKey, String atPeakKey) {
        Map<String, Object> m = new HashMap<>();
        m.put("song_id", songId);
        m.put("song_name", name);
        m.put("peak_position", peak);
        m.put(totalKey, total);
        m.put(atPeakKey, atPeak);
        m.put("debut_date", debut);
        m.put("peak_date", debut);
        return m;
    }

    private static Document renderTab(ChartHistoryViewDTO view) {
        var files = new ClassLoaderTemplateResolver();
        files.setPrefix("templates/");
        files.setSuffix(".html");
        files.setCheckExistence(true);
        files.setOrder(1);
        var strings = new StringTemplateResolver();
        strings.setOrder(2);
        var engine = new SpringTemplateEngine();
        engine.setTemplateResolvers(Set.of(files, strings));
        var servletContext = new MockServletContext();
        var exchange = JakartaServletWebApplication.buildApplication(servletContext)
                .buildExchange(new MockHttpServletRequest(servletContext), new MockHttpServletResponse());
        var context = new WebContext(exchange, Locale.ENGLISH, Map.of("view", view));
        return Jsoup.parse(engine.process(
                "<div th:replace=\"~{fragments/detail-chart-history :: tab(${view}, 'artist')}\"></div>", context));
    }
}
