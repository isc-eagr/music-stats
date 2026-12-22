package library;

import library.controller.PlaygroundController;
import library.service.MaleFunFactsService;
import library.service.MaleFunFactsService.MaleFunFacts;
import library.service.MaleFunFactsService.Row;
import library.service.PlaygroundService;
import org.jsoup.Jsoup;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.ui.ExtendedModelMap;
import org.thymeleaf.context.Context;
import org.thymeleaf.spring6.SpringTemplateEngine;
import org.thymeleaf.templateresolver.ClassLoaderTemplateResolver;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Locale;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class MaleFunFactsServiceTest {
    private SingleConnectionDataSource dataSource;
    private JdbcTemplate jdbc;
    private MaleFunFactsService service;

    @BeforeEach
    void setup() {
        dataSource = new SingleConnectionDataSource("jdbc:sqlite::memory:", true);
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("CREATE TABLE Artist (id INTEGER PRIMARY KEY, name TEXT, gender_id INTEGER, is_band INTEGER, country TEXT, birth_date TEXT, death_date TEXT)");
        jdbc.execute("CREATE TABLE Album (id INTEGER PRIMARY KEY, artist_id INTEGER, name TEXT)");
        jdbc.execute("CREATE TABLE Song (id INTEGER PRIMARY KEY, artist_id INTEGER, album_id INTEGER, name TEXT, length_seconds INTEGER, override_gender_id INTEGER)");
        jdbc.execute("CREATE TABLE Play (id INTEGER PRIMARY KEY, play_date TEXT, song_id INTEGER)");
        jdbc.execute("""
                INSERT INTO Artist VALUES (1, 'Rauw', 2, 0, 'Puerto Rico', '1993-01-10', NULL),
                    (2, 'Banda', 2, 1, 'Mexico', NULL, NULL), (3, 'Selena', 1, 0, NULL, NULL, NULL),
                    (4, 'Gone', 2, 0, 'United States', '1998-10-30', '2018-06-18')""");
        jdbc.execute("INSERT INTO Album VALUES (1, 1, 'Album One'), (2, 4, 'Album Two')");
        jdbc.execute("""
                INSERT INTO Song VALUES (1, 1, 1, 'A', 200, NULL), (2, 1, 1, 'B', 100, NULL), (3, 2, NULL, 'C', 300, NULL),
                    (4, 3, NULL, 'D', 100, NULL), (5, 3, NULL, 'E', 100, 2), (6, 4, 2, 'F', 60, NULL)""");
        jdbc.execute("CREATE TABLE AlbumImage (id INTEGER PRIMARY KEY, album_id INTEGER, image BLOB)");
        for (String table : new String[] {"Genre", "Language", "Ethnicity"}) {
            jdbc.execute("CREATE TABLE " + table + " (id INTEGER PRIMARY KEY, name TEXT)");
            jdbc.execute("ALTER TABLE Artist ADD COLUMN " + table.toLowerCase() + "_id INTEGER");
            jdbc.execute("ALTER TABLE Song ADD COLUMN override_" + table.toLowerCase() + "_id INTEGER");
        }
        jdbc.execute("ALTER TABLE Album ADD COLUMN override_genre_id INTEGER");
        jdbc.execute("ALTER TABLE Album ADD COLUMN override_language_id INTEGER");
        jdbc.execute("ALTER TABLE Album ADD COLUMN image BLOB");
        jdbc.execute("INSERT INTO Genre VALUES (1, 'Reggaeton'), (2, 'Tejano'), (3, 'Rap')");
        jdbc.execute("INSERT INTO Language VALUES (1, 'Spanish'), (2, 'English')");
        jdbc.execute("INSERT INTO Ethnicity VALUES (1, 'Latino')");
        jdbc.execute("UPDATE Artist SET genre_id = CASE id WHEN 3 THEN 2 ELSE 1 END, language_id = 1, ethnicity_id = CASE id WHEN 4 THEN NULL ELSE 1 END");
        String[][] plays = {
                {"2024-01-01 10:00", "1"}, {"2024-01-02 11:00", "2"}, {"2024-01-03 09:00", "1"}, {"2024-01-05 09:00", "1"},
                {"2020-05-01 10:00", "3"}, {"2020-05-01 11:00", "3"}, {"2019-02-01 08:00", "6"},
                {"2024-01-01 12:00", "4"}, {"2024-02-01 12:00", "5"}, {"2024-01-01 13:00", null},
                // The excluded initial-load day must not count anywhere.
                {"2005-02-13 04:20", "6"}, {"2005-02-13 04:20", "1"}};
        for (String[] play : plays) jdbc.update("INSERT INTO Play (play_date, song_id) VALUES (?, ?)", play[0], play[1]);
        jdbc.execute("CREATE TABLE Chart (id INTEGER PRIMARY KEY, chart_type TEXT, period_key TEXT, period_start_date TEXT, period_end_date TEXT, period_type TEXT)");
        jdbc.execute("CREATE TABLE ChartEntry (id INTEGER PRIMARY KEY, chart_id INTEGER, position INTEGER, song_id INTEGER, album_id INTEGER, play_count INTEGER)");
        jdbc.execute("""
                INSERT INTO Chart VALUES (1, 'song', '2024-W01', '2024-01-01', '2024-01-07', 'weekly'), (2, 'song', '2024-W02', '2024-01-08', '2024-01-14', 'weekly'),
                    (3, 'song', '2024-W03', '2024-01-15', '2024-01-21', 'weekly'), (4, 'song', '2024-W04', '2024-01-22', '2024-01-28', 'weekly'),
                    (5, 'song', '2005-W06', '2005-02-07', '2005-02-13', 'weekly'), (6, 'album', '2024-W01', '2024-01-01', '2024-01-07', 'weekly'),
                    (7, 'song', '2024-Winter', '2024-01-01', '2024-03-31', 'seasonal')""");
        jdbc.execute("""
                INSERT INTO ChartEntry (chart_id, position, song_id, album_id) VALUES (1, 1, 1, NULL), (1, 2, 4, NULL), (2, 1, 1, NULL), (2, 2, 3, NULL),
                    (3, 1, 4, NULL), (3, 2, 1, NULL), (4, 1, 1, NULL), (5, 1, 6, NULL), (6, 1, NULL, 1), (7, 1, 6, NULL)""");
        service = serviceOn("2026-10-30");
    }

    @AfterEach
    void cleanup() {
        dataSource.destroy();
    }

    @Test
    void heroCountsMalePlaysIncludingSongGenderOverrides() {
        MaleFunFacts facts = service.getFacts(null);
        assertThat(facts.stats()).extracting(MaleFunFactsService.Stat::value).containsExactly("8", "24m", "4");
        assertThat(facts.stats()).extracting(MaleFunFactsService.Stat::detail)
                .containsExactly("80.0% of all plays", "0.4 hours of nonstop music", "5 songs · 2 albums");
        assertThat(facts.split().male()).isEqualTo(80.0);
        assertThat(facts.split().female()).isEqualTo(10.0);
        assertThat(facts.split().other()).isEqualTo(10.0);
        assertThat(facts.split().solo()).isEqualTo(75.0);
        assertThat(facts.waffle()).hasSize(100);
        assertThat(facts.waffle().stream().filter("male"::equals)).hasSize(80);
        assertThat(facts.waffle().stream().filter("female"::equals)).hasSize(10);
        assertThat(facts.top()).extracting(MaleFunFactsService.TopList::key, MaleFunFactsService.TopList::shape)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("artists", "artist"), org.assertj.core.groups.Tuple.tuple("songs", "cover"), org.assertj.core.groups.Tuple.tuple("albums", "cover"));
        assertThat(facts.top().getFirst().rows()).extracting(Row::name).containsExactly("Rauw", "Banda", "Selena", "Gone");
        assertThat(facts.top().getFirst().rows().getFirst()).extracting(Row::href, Row::detail, Row::value)
                .containsExactly("/artists/1", null, "4");
    }

    @Test
    void topListsRankSongsAndAlbumsWithTheirArtists() {
        MaleFunFacts facts = service.getFacts(null);
        // Song E belongs to Selena but its gender override makes it male
        assertThat(facts.top().get(1).rows()).extracting(Row::name, Row::detail, Row::value).startsWith(
                org.assertj.core.groups.Tuple.tuple("A", "Rauw", "3"), org.assertj.core.groups.Tuple.tuple("C", "Banda", "2"), org.assertj.core.groups.Tuple.tuple("B", "Rauw", "1"), org.assertj.core.groups.Tuple.tuple("E", "Selena", "1"));
        assertThat(facts.top().get(1).rows().get(1).width()).isEqualTo(66.7);
        assertThat(facts.top().get(2).rows()).extracting(Row::name, Row::detail, Row::imageUrl, Row::width).containsExactly(
                org.assertj.core.groups.Tuple.tuple("Album One", "Rauw", "/albums/1/image?thumbnail=true", 100.0), org.assertj.core.groups.Tuple.tuple("Album Two", "Gone", "/albums/2/image?thumbnail=true", 25.0));
    }

    @Test
    void nonstopTimeReadsInYearsDaysOrHours() {
        assertThat(MaleFunFactsService.formatDuration(76_454_000)).isEqualTo("884d 21h");
        assertThat(MaleFunFactsService.nonstop(76_454_000)).isEqualTo("2.4 years of nonstop music");
        assertThat(MaleFunFactsService.nonstop(3 * 86_400)).isEqualTo("3.0 days of nonstop music");
    }

    @Test
    void timelineDrawsTheShareLineAndSkipsEmptyYears() {
        MaleFunFacts facts = service.getFacts(null);
        assertThat(facts.timeline()).extracting(MaleFunFactsService.TimelineBar::label)
                .containsExactly("2019", "2020", "2021", "2022", "2023", "2024");
        assertThat(facts.timeline().getLast().height()).isEqualTo(100.0);
        assertThat(facts.timeline().get(2).total()).isZero();
        assertThat(facts.timelineWidth()).isEqualTo(60);
        // 2019 and 2020 are 100% male (top of the line's scale), 2024 is 71.4%; the line breaks over the empty 2021-2023
        assertThat(facts.sharePath()).isEqualTo("M 5 10.0 L 15 10.0 M 55 78.1");
        assertThat(facts.timelineNotes()).extracting(MaleFunFactsService.Highlight::text)
                .contains("in 2019, where it starts", "in 2024, the least male year", "busiest year, 5 male plays");
        assertThat(service.getFacts(2024).timeline()).hasSize(12).first()
                .extracting(MaleFunFactsService.TimelineBar::label).isEqualTo("Jan");
    }

    @Test
    void heatmapMarksTheMostAndLeastMaleWeekdays() {
        MaleFunFacts facts = service.getFacts(null);
        assertThat(facts.heatmap()).hasSize(7).allSatisfy(row -> assertThat(row.cells()).hasSize(24));
        assertThat(facts.heatmap().getFirst().label()).isEqualTo("Mon");
        assertThat(facts.heatmap()).filteredOn(row -> row.tone().equals("high")).hasSize(1);
        assertThat(facts.heatmap()).filteredOn(row -> row.tone().equals("low")).hasSize(1);
        assertThat(facts.heatNotes()).isNotEmpty();
    }

    @Test
    void monthOfYearDotsSitAboveOrBelowTheAverage() {
        var months = service.getFacts(null).monthsOfYear();
        assertThat(months).hasSize(12);
        // January is 4 of 6 plays (66.7%) against an 80% average; February and May are the furthest above (+20)
        assertThat(months.getFirst()).extracting(MaleFunFactsService.MonthTile::label, MaleFunFactsService.MonthTile::share,
                MaleFunFactsService.MonthTile::plays, MaleFunFactsService.MonthTile::delta, MaleFunFactsService.MonthTile::position,
                MaleFunFactsService.MonthTile::above).containsExactly("January", 66.7, "6", -13.3, 76.7, false);
        assertThat(months.get(1)).extracting(MaleFunFactsService.MonthTile::position, MaleFunFactsService.MonthTile::above).containsExactly(10.0, true);
        assertThat(months.get(2)).extracting(MaleFunFactsService.MonthTile::plays, MaleFunFactsService.MonthTile::position).containsExactly("0", 50.0);
        assertThat(service.getFacts(2024).monthsOfYear()).isEmpty();
    }

    @Test
    void alwaysAroundMetersMeasureTheShareOfThePeriod() {
        MaleFunFacts facts = service.getFacts(null);
        assertThat(facts.coverage()).extracting(MaleFunFactsService.Coverage::key).containsExactly("days", "weeks", "months");
        // First counted play is 01/02/2019 (13/02/2005 is excluded); the clock says 30/10/2026.
        Row days = facts.coverage().getFirst().rows().getFirst();
        assertThat(days).extracting(Row::name, Row::value, Row::detail, Row::width).containsExactly("Rauw", "4", "0.1% of 2,829 days", 0.1);
        assertThat(facts.coverage().get(2).foot()).isEqualTo("Months with at least one play, out of 93 months.");
        assertThat(facts.streaks().getFirst()).extracting(Row::name, Row::detail, Row::count).containsExactly("Rauw", "01/01/2024 to 03/01/2024", 3L);
        assertThat(service.getFacts(2024).coverage().getFirst().rows().getFirst().detail()).isEqualTo("1.1% of 366 days");
    }

    @Test
    void ridesKeepArtistsWithTenPlaysOnTheirFullSpan() {
        assertThat(service.getFacts(null).rides()).isEmpty();
        for (int day = 1; day <= 10; day++) {
            jdbc.update("INSERT INTO Play (play_date, song_id) VALUES (?, 3)", String.format("2022-03-%02d 10:00", day));
        }
        var ride = service.getFacts(null).rides().getFirst();
        assertThat(ride).extracting(MaleFunFactsService.Ride::name, MaleFunFactsService.Ride::since, MaleFunFactsService.Ride::latest,
                MaleFunFactsService.Ride::plays, MaleFunFactsService.Ride::years, MaleFunFactsService.Ride::size)
                .containsExactly("Banda", "01/05/2020", "10/03/2022", "12", "1.9", 56L);
    }

    @Test
    void weeklyChartFactsSkipTheExcludedWeekAndTrackNumberOneRuns() {
        var charts = service.getFacts(null).charts();
        assertThat(charts.gauges()).extracting(MaleFunFactsService.Gauge::value).containsExactly("3", "1", "1", "1");
        assertThat(charts.gauges()).extracting(MaleFunFactsService.Gauge::percent).containsExactly(75.0, 100.0, 50.0, 100.0);
        assertThat(charts.gauges().getFirst().detail()).isEqualTo("75.0% of 4 weeks");
        assertThat(charts.gauges().get(2).detail()).isEqualTo("of 2 male songs charted");
        assertThat(charts.runs().getFirst()).extracting(Row::name, Row::detail, Row::count)
                .containsExactly("A", "Rauw · 01/01/2024 to 14/01/2024", 2L);
        assertThat(charts.crowns().getFirst()).extracting(Row::name, Row::detail, Row::count).containsExactly("Rauw", "1 different #1 songs", 3L);
        assertThat(charts.songCrowns()).extracting(Row::name, Row::detail, Row::count)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("A", "Rauw · 4 weeks charted", 3L));
        assertThat(charts.staying()).extracting(Row::name, Row::detail, Row::width)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("A", "Rauw · peak #1", 100.0), org.assertj.core.groups.Tuple.tuple("C", "Banda · peak #2", 25.0));
        assertThat(charts.charted()).extracting(MaleFunFactsService.Charted::name, MaleFunFactsService.Charted::weeks)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("Rauw", "4"), org.assertj.core.groups.Tuple.tuple("Banda", "1"));
        assertThat(charts.albums().getFirst()).extracting(MaleFunFactsService.AlbumLife::name, MaleFunFactsService.AlbumLife::numberOneWeeks,
                MaleFunFactsService.AlbumLife::numberOneShare).containsExactly("Album One", "1", 100.0);
        assertThat(service.getFacts(2023).charts().gauges().getFirst().detail()).isEqualTo("0.0% of 0 weeks");
    }

    @Test
    void thenAndNowListsMissingMenAndMemorials() {
        MaleFunFacts facts = service.getFacts(null);
        assertThat(facts.missing()).extracting(Row::name, Row::detail, Row::value)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("Banda", "Last played 01/05/2020", "6.5 yrs"),
                        org.assertj.core.groups.Tuple.tuple("Gone", "Last played 01/02/2019", "7.7 yrs"));
        assertThat(facts.missing().get(1).width()).isEqualTo(100.0);
        assertThat(facts.memorials()).singleElement().extracting(MaleFunFactsService.Memorial::name, MaleFunFactsService.Memorial::died,
                MaleFunFactsService.Memorial::year, MaleFunFactsService.Memorial::x, MaleFunFactsService.Memorial::labelTop)
                .containsExactly("Gone", "18/06/2018", "2018", 50.0, 0);
        assertThat(service.getFacts(2024).missing()).isEmpty();
    }

    @Test
    void yearModeOnlyCountsThatYear() {
        MaleFunFacts facts = service.getFacts(2024);
        assertThat(facts.stats().getFirst().value()).isEqualTo("5");
        assertThat(facts.stats().getFirst().detail()).isEqualTo("71.4% of all plays");
        assertThat(facts.top().getFirst().rows()).extracting(Row::name).containsExactly("Rauw", "Selena");
    }

    @Test
    void manOfTheYearNamesTheWinnerRunnerUpAndNewcomerOfEachYear() {
        // Banda takes 2020 and 2021 in a row; Rauw takes 2024 and 2026, with no plays in 2025.
        jdbc.update("INSERT INTO Play (play_date, song_id) VALUES ('2021-01-01 10:00', 3), ('2026-01-01 10:00', 1), ('2026-01-02 10:00', 1), ('2026-01-03 10:00', 3)");
        jdbc.update("INSERT INTO AlbumImage (album_id) VALUES (1)");
        var men = service.getFacts(null).manOfTheYear();
        assertThat(men.title()).isEqualTo("5 years, 3 different men");
        assertThat(men.since()).isEqualTo(2019);
        assertThat(men.years()).extracting(MaleFunFactsService.YearWinner::year, MaleFunFactsService.YearWinner::name,
                MaleFunFactsService.YearWinner::plays, MaleFunFactsService.YearWinner::repeat).containsExactly(
                org.assertj.core.groups.Tuple.tuple(2019, "Gone", "1", false), org.assertj.core.groups.Tuple.tuple(2020, "Banda", "2", true),
                org.assertj.core.groups.Tuple.tuple(2021, "Banda", "1", true), org.assertj.core.groups.Tuple.tuple(2024, "Rauw", "4", true),
                org.assertj.core.groups.Tuple.tuple(2026, "Rauw", "2", true));
        // The first year has no newcomer, and nobody was new in 2021
        assertThat(men.years()).extracting(year -> year.newcomer() == null ? null : year.newcomer().name()).containsExactly(null, "Banda", null, "Rauw", null);
        assertThat(men.years()).extracting(year -> year.runnerUp() == null ? null : year.runnerUp().name()).containsExactly(null, null, null, "Selena", "Banda");
        // Only an album with art can stand in for a missing photo
        assertThat(men.years()).extracting(MaleFunFactsService.YearWinner::coverUrl)
                .containsExactly(null, null, null, "/albums/1/image?thumbnail=true", "/albums/1/image?thumbnail=true");
        assertThat(men.notes()).extracting(note -> note.value() + " " + note.text()).containsExactly("2 years Banda, 2020 to 2021 in a row",
                "2 years Rauw: 2024, 2026", "1 play between Rauw and Banda in 2026 so far", "4 Rauw in 2024, the biggest year any man has had");
        assertThat(service.getFacts(2024).manOfTheYear()).isNull();
    }

    @Test
    void whereTheMenRuleFollowsOverridesAndRanksByMalePlays() {
        var territories = service.getFacts(null).territories();
        assertThat(territories).extracting(MaleFunFactsService.Territory::key).containsExactly("genre", "language", "ethnicity", "country");
        // Selena's own song D is female, her song E counts as male through its gender override
        assertThat(territories.getFirst().rows()).extracting(MaleFunFactsService.TerritoryRow::name, MaleFunFactsService.TerritoryRow::href,
                MaleFunFactsService.TerritoryRow::male, MaleFunFactsService.TerritoryRow::total, MaleFunFactsService.TerritoryRow::share,
                MaleFunFactsService.TerritoryRow::color).containsExactly(
                org.assertj.core.groups.Tuple.tuple("Reggaeton", "/genres/1", "7", "7", 100.0, "#c4b5fd"),
                org.assertj.core.groups.Tuple.tuple("Tejano", "/genres/2", "1", "2", 50.0, "#383547"));
        assertThat(territories.get(3).rows()).extracting(MaleFunFactsService.TerritoryRow::name, MaleFunFactsService.TerritoryRow::href, MaleFunFactsService.TerritoryRow::male)
                .containsExactly(org.assertj.core.groups.Tuple.tuple("Puerto Rico", "/countries/Puerto%20Rico", "4"), org.assertj.core.groups.Tuple.tuple("Mexico", "/countries/Mexico", "2"),
                        org.assertj.core.groups.Tuple.tuple("United States", "/countries/United%20States", "1"), org.assertj.core.groups.Tuple.tuple("Unknown", null, "1"));
        assertThat(territories.get(2).rows().getLast()).extracting(MaleFunFactsService.TerritoryRow::name, MaleFunFactsService.TerritoryRow::color)
                .containsExactly("Unknown", library.util.MeasureColors.UNKNOWN);

        // An album override beats the artist, a song override beats the album
        jdbc.update("UPDATE Album SET override_genre_id = 3, override_language_id = 2 WHERE id = 1");
        jdbc.update("UPDATE Song SET override_genre_id = 2 WHERE id = 2");
        territories = service.getFacts(null).territories();
        assertThat(territories.getFirst().rows()).extracting(MaleFunFactsService.TerritoryRow::name, MaleFunFactsService.TerritoryRow::male).containsExactly(
                org.assertj.core.groups.Tuple.tuple("Rap", "3"), org.assertj.core.groups.Tuple.tuple("Reggaeton", "3"), org.assertj.core.groups.Tuple.tuple("Tejano", "2"));
        assertThat(territories.get(1).rows()).extracting(MaleFunFactsService.TerritoryRow::name, MaleFunFactsService.TerritoryRow::male).containsExactly(
                org.assertj.core.groups.Tuple.tuple("Spanish", "4"), org.assertj.core.groups.Tuple.tuple("English", "4"));
        assertThat(service.getFacts(2020).territories().getFirst().rows()).extracting(MaleFunFactsService.TerritoryRow::name).containsExactly("Reggaeton");
    }

    @Test
    void controllerAndTemplateRenderEverySection() throws IOException {
        var model = new ExtendedModelMap();
        var controller = new PlaygroundController(new PlaygroundService(jdbc), service);
        assertThat(controller.playground(null, "male", "artists", model)).isEqualTo("playground");
        assertThat(model.get("selectedYear")).isNull();

        var resolver = new ClassLoaderTemplateResolver();
        resolver.setPrefix("templates/");
        resolver.setSuffix(".html");
        var engine = new SpringTemplateEngine();
        engine.setTemplateResolver(resolver);
        var html = engine.process("fragments/male-facts-view", Set.of("male-facts-view"), new Context(Locale.ENGLISH, model.asMap()));
        var document = Jsoup.parse(html);
        assertThat(document.select(".mf-chip.active").text()).isEqualTo("All time");
        assertThat(document.select("#male-facts-year option").last().text()).isEqualTo("2005");
        assertThat(document.select(".mf-waffle span")).hasSize(100);
        assertThat(document.select(".mf-waffle span.male")).hasSize(80);
        assertThat(document.select(".mf-bday, .mf-podium, .mf-avatar")).isEmpty();
        assertThat(document.select(".mf-top-card h3").eachText()).containsExactly("Top male artists", "Top male songs", "Top male albums");
        assertThat(document.select(".mf-toplist.artist li.first a").last().text()).isEqualTo("Rauw");
        assertThat(document.select(".mf-toplist.artist img").first().attr("src")).isEqualTo("/artists/1/image?thumbnail=true");
        assertThat(document.select(".mf-toplist.artist small")).isEmpty();
        assertThat(document.select(".mf-toplist.cover").get(0).select("img").first().attr("src")).isEqualTo("/songs/1/cover?thumbnail=true");
        assertThat(document.select(".mf-toplist.cover").get(0).select(".mf-thumb.cover-ph-song")).hasSize(5);
        assertThat(document.select(".mf-toplist.cover").get(1).select(".mf-thumb.cover-ph-album")).hasSize(2);
        assertThat(document.select("#mf-timeline-heading").text()).isEqualTo("Male plays by year");
        assertThat(document.text()).doesNotContain("The takeover");
        assertThat(document.select(".mf-timeline-col")).hasSize(6);
        assertThat(document.select(".mf-timeline path").attr("d")).isEqualTo("M 5 10.0 L 15 10.0 M 55 78.1");
        assertThat(document.select(".mf-heat-cell")).hasSize(168);
        assertThat(document.select(".mf-months li")).hasSize(12);
        assertThat(document.select("[role=tabpanel]")).hasSize(7);
        assertThat(document.select("[role=tabpanel][hidden]")).hasSize(5);
        assertThat(document.select("#mf-panel-genre .mf-territory li")).hasSize(2);
        assertThat(document.select("#mf-panel-country .mf-territory li").last().text()).startsWith("Unknown");
        assertThat(document.select("[data-mf-more]")).isEmpty();
        assertThat(document.select(".mf-moy li")).hasSize(3);
        assertThat(document.select(".mf-moy li").first().select(".rival em").eachText()).containsExactly("nobody", "first year");
        assertThat(document.select(".mf-chains li").first().select(".mf-squares i")).hasSize(3);
        assertThat(document.select(".mf-gauge")).hasSize(2);
        assertThat(document.select(".mf-funnel")).hasSize(2);
        assertThat(document.select(".mf-section h2").eachText()).containsExactly("Most played", "Man of the year", "Always around", "Men on your weekly charts", "Then and now");
        assertThat(document.select(".mf-missing li")).hasSize(2);
        assertThat(document.select(".mf-memorial .name b").text()).isEqualTo("Gone");
        assertThat(document.select(".mf-memorial .name small").text()).isEqualTo("2018 · 1 plays");

        try (InputStream css = getClass().getClassLoader().getResourceAsStream("static/css/playground-male-facts.css")) {
            String styles = new String(css.readAllBytes(), StandardCharsets.UTF_8);
            assertThat(styles).doesNotContain("#ff6b9d").doesNotContain("--female");
            // Images are never round: artists 2:3, covers square
            assertThat(styles).contains(".mf-toplist.artist .mf-thumb { width: 40px; aspect-ratio: 2 / 3; }")
                    .containsPattern("\\.mf-moy-photo \\{[^}]*aspect-ratio: 2 / 3;[^}]*border-radius: 10px;")
                    .containsPattern("\\.mf-thumb \\{[^}]*aspect-ratio: 1;[^}]*border-radius: 6px;");
        }
    }

    private MaleFunFactsService serviceOn(String day) {
        return new MaleFunFactsService(jdbc, Clock.fixed(Instant.parse(day + "T18:00:00Z"), ZoneId.of("America/Mexico_City")));
    }
}
