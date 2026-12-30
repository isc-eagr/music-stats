package library;

import library.dto.TimeframeCardDTO;
import library.service.AlbumFullListenCalculator;
import library.service.AppConfigService;
import library.service.CatalogDetailService;
import library.service.CatalogDetailService.HeroBar;
import library.service.CatalogDetailService.MixCell;
import library.service.CatalogDetailService.MixRow;
import library.service.TimeframeDetailService;
import library.service.TimeframeDetailService.Detail;
import library.service.TimeframePeriod;
import library.service.TimeframeService;
import library.util.MeasureColors;
import org.jsoup.nodes.Document;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import java.time.LocalDate;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

class TimeframeDetailServiceTest {
    private static final LocalDate TODAY = LocalDate.of(2026, 11, 18);

    private SingleConnectionDataSource dataSource;
    private JdbcTemplate jdbc;
    private TimeframeDetailService service;

    @BeforeEach
    void setup() {
        dataSource = new SingleConnectionDataSource("jdbc:sqlite::memory:", true);
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("CREATE TABLE Gender (id INTEGER PRIMARY KEY, name TEXT)");
        jdbc.execute("CREATE TABLE Genre (id INTEGER PRIMARY KEY, name TEXT)");
        jdbc.execute("CREATE TABLE SubGenre (id INTEGER PRIMARY KEY, name TEXT, parent_genre_id INTEGER)");
        jdbc.execute("CREATE TABLE Language (id INTEGER PRIMARY KEY, name TEXT)");
        jdbc.execute("CREATE TABLE Ethnicity (id INTEGER PRIMARY KEY, name TEXT)");
        jdbc.execute("CREATE TABLE Artist (id INTEGER PRIMARY KEY, name TEXT, gender_id INTEGER, country TEXT, ethnicity_id INTEGER,"
                + " genre_id INTEGER, subgenre_id INTEGER, language_id INTEGER)");
        jdbc.execute("CREATE TABLE Album (id INTEGER PRIMARY KEY, artist_id INTEGER, name TEXT, override_genre_id INTEGER,"
                + " override_subgenre_id INTEGER, override_language_id INTEGER)");
        jdbc.execute("CREATE TABLE Song (id INTEGER PRIMARY KEY, artist_id INTEGER, album_id INTEGER, name TEXT, length_seconds INTEGER,"
                + " override_genre_id INTEGER, override_subgenre_id INTEGER, override_language_id INTEGER, override_gender_id INTEGER,"
                + " override_ethnicity_id INTEGER)");
        jdbc.execute("CREATE TABLE Play (id INTEGER PRIMARY KEY AUTOINCREMENT, play_date TEXT, song_id INTEGER, account TEXT)");
        jdbc.execute("CREATE TABLE Chart (id INTEGER PRIMARY KEY, chart_type TEXT, period_key TEXT, period_start_date TEXT,"
                + " period_end_date TEXT, period_type TEXT, is_finalized INTEGER)");
        jdbc.execute("CREATE TABLE ChartEntry (id INTEGER PRIMARY KEY, chart_id INTEGER, position INTEGER, song_id INTEGER,"
                + " album_id INTEGER, play_count INTEGER)");

        jdbc.execute("INSERT INTO Gender VALUES (1, 'Female'), (2, 'Male')");
        jdbc.execute("INSERT INTO Genre VALUES (1, 'Reggaeton'), (2, 'Pop')");
        jdbc.execute("INSERT INTO Language VALUES (1, 'Spanish')");
        jdbc.execute("INSERT INTO Ethnicity VALUES (1, 'Latino')");
        jdbc.execute("INSERT INTO Artist VALUES (1, 'Bad Bunny', 2, 'Puerto Rico', 1, 1, NULL, 1),"
                + " (2, 'Karol G', 1, 'Colombia', 1, 1, NULL, 1), (3, 'Selena', 1, 'United States', 1, 2, NULL, 1),"
                + " (4, 'Old Band', 2, 'Mexico', NULL, NULL, NULL, NULL)");
        jdbc.execute("INSERT INTO Album VALUES (10, 1, 'Un Verano', NULL, NULL, NULL), (20, 2, 'Bichota', NULL, NULL, NULL)");
        for (int i = 0; i < 8; i++) {
            jdbc.update("INSERT INTO Song VALUES (?, 1, 10, ?, 180, NULL, NULL, NULL, NULL, NULL)", 100 + i, "Track " + (i + 1));
        }
        jdbc.execute("INSERT INTO Song VALUES (200, 2, 20, 'Provenza', 200, NULL, NULL, NULL, NULL, NULL),"
                + " (300, 3, NULL, 'Bidi Bidi', 150, NULL, NULL, NULL, NULL, NULL),"
                + " (400, 4, NULL, 'Old Song', 240, NULL, NULL, NULL, NULL, NULL)");
        // Release dates: Un Verano's tracks inherit 2024, Provenza overrides its 2023 album, Bidi Bidi has its own
        jdbc.execute("ALTER TABLE Album ADD COLUMN release_date TEXT");
        jdbc.execute("ALTER TABLE Song ADD COLUMN release_date TEXT");
        jdbc.execute("UPDATE Album SET release_date = CASE id WHEN 10 THEN '2024-03-01' ELSE '2023-05-01' END");
        jdbc.execute("UPDATE Song SET release_date = '2024-02-01' WHERE id = 200");
        jdbc.execute("UPDATE Song SET release_date = '2024-06-01 00:00:00' WHERE id = 300");

        play("2005-02-13 12:00", 100);                                   // a lone early day
        play("2023-01-10 10:00", 400);
        play("2023-06-01 10:00", 100);
        for (int i = 0; i < 8; i++) play("2024-03-01 20:" + String.format("%02d", i * 3), 100 + i); // whole album run
        play("2024-03-01 23:50", 200);                                   // Karol G discovered, session runs past midnight
        play("2024-03-02 00:05", 200);
        play("2024-03-02 12:00", 300);                                   // Selena discovered, female-won day
        play("2024-03-02 12:03", 300);
        play("2024-03-03 10:00", 100);
        play("2024-03-04 10:00", 400);                                   // Old Band: farewell, away too short for a comeback
        play("2025-01-05 10:00", 300);
        play("2025-03-01 10:00", 100);
        jdbc.execute("INSERT INTO Chart VALUES (1, 'song', '2024', '2024-01-01', '2024-12-31', 'yearly', 1)");
        jdbc.execute("INSERT INTO ChartEntry VALUES (1, 1, 1, 100, NULL, 9)");
        service = new TimeframeDetailService(jdbc);
    }

    @AfterEach
    void cleanup() {
        dataSource.destroy();
    }

    private void play(String date, int songId) {
        jdbc.update("INSERT INTO Play (play_date, song_id, account) VALUES (?, ?, 'vatito')", date, songId);
    }

    private Optional<Detail> build(String type, String key, LocalDate today) {
        return service.build(type, key, today);
    }

    @Test
    void periodsUseTheListPageKeysAndRanges() {
        // Week 00 days belong to the previous year's last week, which runs into January
        TimeframePeriod lastWeek = TimeframePeriod.of("weeks", LocalDate.of(2025, 1, 3));
        assertThat(lastWeek.key()).isEqualTo("2024-W53");
        assertThat(lastWeek.from()).isEqualTo(LocalDate.of(2024, 12, 30));
        assertThat(lastWeek.to()).isEqualTo(LocalDate.of(2025, 1, 5));
        assertThat(TimeframePeriod.parse("weeks", "2025-W11").orElseThrow().from()).isEqualTo(LocalDate.of(2025, 3, 17));
        assertThat(TimeframePeriod.parse("weeks", "2025-W11").orElseThrow().name()).isEqualTo("Week 11, 2025");
        // Winter is December of the previous year to the end of February, leap day included
        TimeframePeriod winter = TimeframePeriod.parse("seasons", "2024-Winter").orElseThrow();
        assertThat(winter.from()).isEqualTo(LocalDate.of(2023, 12, 1));
        assertThat(winter.to()).isEqualTo(LocalDate.of(2024, 2, 29));
        assertThat(winter.name()).isEqualTo("Winter 2024");
        assertThat(winter.plural()).isEqualTo("winters");
        assertThat(winter.comparison().key()).isEqualTo("2023-Winter");
        assertThat(TimeframePeriod.parse("months", "2025-03").orElseThrow().comparison().key()).isEqualTo("2024-03");
        assertThat(TimeframePeriod.parse("years", "2024").orElseThrow().comparison().key()).isEqualTo("2023");
        assertThat(TimeframePeriod.parse("decades", "2010s").orElseThrow().to()).isEqualTo(LocalDate.of(2019, 12, 31));
        assertThat(TimeframePeriod.parse("days", "2025-03-21").orElseThrow().name()).isEqualTo("21/03/2025");
        assertThat(TimeframePeriod.parse("days", "2025-03-21").orElseThrow().shortName("weeks")).isEqualTo("Fri 21");
        assertThat(TimeframePeriod.parse("years", "2024").orElseThrow().children("months")).hasSize(12);
        assertThat(TimeframePeriod.parse("weeks", "2025-W1")).isEmpty();
        assertThat(TimeframePeriod.parse("seasons", "2025-Autumn")).isEmpty();
        assertThat(TimeframePeriod.parse("decades", "2015s")).isEmpty();
        assertThat(TimeframePeriod.parse("years", "abc")).isEmpty();
    }

    @Test
    void jumpToPicksThePeriodHoldingTheDate() {
        assertThat(TimeframePeriod.picked("days", 2025, 3, 21, TODAY).key()).isEqualTo("2025-03-21");
        // The days before a year's first Monday belong to the previous year's last week
        assertThat(TimeframePeriod.picked("weeks", 2025, 1, 3, TODAY).key()).isEqualTo("2024-W53");
        assertThat(TimeframePeriod.picked("months", 2025, 7, 1, TODAY).key()).isEqualTo("2025-07");
        // A season comes as its first month: Winter is January of the year that names it
        assertThat(TimeframePeriod.picked("seasons", 2025, 1, 1, TODAY).key()).isEqualTo("2025-Winter");
        assertThat(TimeframePeriod.picked("seasons", 2025, 9, 1, TODAY).key()).isEqualTo("2025-Fall");
        // A day past the month's end is its last one, and a date still to come is today
        assertThat(TimeframePeriod.picked("days", 2025, 2, 31, TODAY).key()).isEqualTo("2025-02-28");
        assertThat(TimeframePeriod.picked("months", 2026, 12, 1, TODAY).key()).isEqualTo("2026-11");
        // December already counts towards next year's Winter
        assertThat(TimeframePeriod.picked("seasons", 2027, 1, 1, LocalDate.of(2026, 12, 26)).key())
                .isEqualTo("2027-Winter");
    }

    @Test
    void yearHeroBreakdownsAndSlices() {
        Detail d = build("years", "2024", TODAY).orElseThrow();
        assertThat(d.plays()).isEqualTo(14);
        assertThat(d.theme()).isEqualTo("gender-male");
        assertThat(d.inProgress()).isFalse();
        assertThat(d.eyebrow()).isEqualTo("Year · listened");
        assertThat(d.prev().href()).isEqualTo("/years/2023");
        assertThat(d.next().href()).isEqualTo("/years/2025");
        assertThat(d.partOf()).extracting(TimeframeDetailService.NavLink::label).containsExactly("2020s");
        assertThat(d.contains()).extracting(TimeframeDetailService.NavLink::label).startsWith("Winter", "Spring", "Summer", "Fall", "Jan");

        assertThat(d.bars()).extracting(HeroBar::label).containsExactly("Artists", "Albums", "Songs", "Plays", "Time listened",
                "New artists", "Album releases", "Song releases");
        HeroBar plays = d.bars().get(3);
        assertThat(plays.value()).isEqualTo("14");
        // Every share has two decimals and the count it stands for
        assertThat(plays.note()).isEqualTo("▲ 12 · 600.00% vs 2023");
        assertThat(d.bars().get(0).href()).isEqualTo("/artists?listenedDateFrom=2024-01-01&listenedDateTo=2024-12-31&periodLabel=2024&view=table");
        // Releases count the catalog, not plays; songs fall back to the album date unless they have their own
        HeroBar albumReleases = d.bars().get(6), songReleases = d.bars().get(7);
        assertThat(albumReleases.value()).isEqualTo("1");
        assertThat(albumReleases.split().male()).isEqualTo("1");
        assertThat(albumReleases.split().female()).isEqualTo("0");
        assertThat(albumReleases.href()).isEqualTo("/albums?releaseDateMode=between&releaseDateFrom=01/01/2024"
                + "&releaseDateTo=31/12/2024&sortby=release_date&sortdir=asc&view=table");
        assertThat(songReleases.value()).isEqualTo("10");
        assertThat(songReleases.split().title()).isEqualTo("8 male · 80.00% · 2 female · 20.00%");
        assertThat(songReleases.href()).startsWith("/songs?releaseDateMode=between&releaseDateFrom=01/01/2024");
        HeroBar none = build("years", "2025", TODAY).orElseThrow().bars().get(6);
        assertThat(none.value()).isEqualTo("0");
        assertThat(none.href()).isNull();
        // The hero keeps only the two standings; who won, days played and the chart live in their own cards
        assertThat(d.standing()).extracting(TimeframeDetailService.Standing::value).containsExactly("#1", "#3");
        assertThat(d.standing()).extracting(TimeframeDetailService.Standing::label)
                .containsExactly("of 4 years by plays", "of 4 by male share");
        assertThat(d.standing().get(1).note()).isEqualTo("10 male plays · 71.43%");
        assertThat(d.standing()).allMatch(TimeframeDetailService.Standing::top);
        assertThat(d.chart().text()).isEqualTo("Yearly chart #1 · Track 1");
        assertThat(d.chart().href()).isEqualTo("/charts/yearly/2024");

        // Every hero bar carries the gender split the Gender breakdown card used to show
        assertThat(d.bars()).allSatisfy(b -> assertThat(b.split()).isNotNull());
        var playsSplit = d.bars().get(3).split();
        assertThat(playsSplit.male()).isEqualTo("10");
        assertThat(playsSplit.female()).isEqualTo("4");
        assertThat(playsSplit.maleShare()).isEqualTo("71.43");
        assertThat(playsSplit.femaleShare()).isEqualTo("28.57");
        assertThat(playsSplit.title()).isEqualTo("10 male · 71.43% · 4 female · 28.57%");
        assertThat(d.bars().get(0).split().maleHref()).endsWith("&view=table&genderMode=includes&gender=2");
        assertThat(d.mix()).extracting(CatalogDetailService.MixTab::label).containsExactly("Genres", "Languages", "Ethnicities", "Countries", "Release years");
        assertThat(d.mix()).flatExtracting(CatalogDetailService.MixTab::rows).flatExtracting(MixRow::cells).allSatisfy(c -> {
            assertThat(c.share()).matches("\\d+\\.\\d{2}");
            assertThat(c.malePct()).matches("\\d+\\.\\d{2}");
            assertThat(List.of(c.value(), c.male())).doesNotContainNull();
        });
        var genres = d.mix().get(0).rows();
        assertThat(genres).extracting(MixRow::name).containsExactly("Reggaeton", "Pop", "Not set");
        assertThat(genres.get(0).href()).isEqualTo("/library?genre=1");
        String reggaeton = "listenedDateFrom=2024-01-01&listenedDateTo=2024-12-31&periodLabel=2024&genre=1&genreMode=includes";
        assertThat(cell(genres.get(0), "artists").href()).isEqualTo("/artists?" + reggaeton + "&view=table");
        assertThat(cell(genres.get(0), "albums").href()).isEqualTo("/albums?" + reggaeton + "&view=table");
        assertThat(cell(genres.get(0), "plays").href()).isEqualTo("/songs?" + reggaeton + "&sortby=plays&sortdir=desc&view=table");
        assertThat(cell(genres.get(0), "plays").maleHref())
                .isEqualTo("/songs?" + reggaeton + "&gender=2&genderMode=includes&sortby=plays&sortdir=desc&view=table");
        assertThat(genres).extracting(r -> cell(r, "plays").raw()).containsExactly(11L, 2L, 1L);
        assertThat(cell(genres.get(0), "plays").maleRaw()).isEqualTo(9);
        assertThat(cell(genres.get(0), "plays").maleShare()).isEqualTo(81.82);
        assertThat(cell(genres.get(0), "time").raw()).isEqualTo(9 * 180 + 2 * 200);
        assertThat(cell(genres.get(1), "plays").maleShare()).isZero();
        // Artists, albums and songs count each one once per row, as the hero boxes do for the whole period
        assertThat(genres).allSatisfy(r -> assertThat(cell(r, "songs").raw()).isBetween(1L, cell(r, "plays").raw()));
        assertThat(cell(genres.get(0), "artists").raw()).isLessThanOrEqualTo(Long.parseLong(d.bars().get(0).value()));
    }

    @Test
    void newArtistsCountsEveryDiscoveryNotJustTheListedOnes() {
        for (int i = 0; i < 55; i++) {
            jdbc.update("INSERT INTO Artist VALUES (?, ?, ?, NULL, NULL, NULL, NULL, NULL)", 1000 + i, "New " + i, i < 40 ? 2 : 1);
            jdbc.update("INSERT INTO Song VALUES (?, ?, NULL, ?, 180, NULL, NULL, NULL, NULL, NULL, NULL)", 5000 + i, 1000 + i, "Song " + i);
            play("2022-05-" + String.format("%02d", 1 + i % 28) + " 10:" + String.format("%02d", i), 5000 + i);
        }
        Detail d = build("years", "2022", TODAY).orElseThrow();
        assertThat(d.discoveries().artists()).hasSize(50);
        assertThat(d.discoveries().note()).startsWith("55 artists first played · 40 male · 15 female");
        HeroBar fresh = d.bars().get(5);
        assertThat(fresh.label()).isEqualTo("New artists");
        assertThat(fresh.value()).isEqualTo("55");
        assertThat(fresh.split().title()).isEqualTo("40 male · 72.73% · 15 female · 27.27%");
    }

    @Test
    void mixComparesEachShareWithTheComparisonPeriod() {
        Detail d = build("years", "2024", TODAY).orElseThrow();
        assertThat(d.mixCompare()).isEqualTo("vs 2023");
        // 2023 had one Reggaeton play and one without a genre: 78.57% - 50%, 14.29% - 0%, 7.14% - 50%
        var genres = d.mix().get(0).rows();
        assertThat(genres).extracting(r -> cell(r, "plays").delta()).containsExactly("+28.57", "+14.29", "\u221242.86");
        assertThat(genres).extracting(r -> cell(r, "plays").tone()).containsExactly("up", "up", "down");
        assertThat(cell(genres.get(2), "plays").deltaPts()).isEqualTo(-42.86);
        // Every measure moves against the same period, not just plays
        assertThat(genres).flatExtracting(MixRow::cells).allSatisfy(c -> assertThat(c.delta()).isNotNull());
        // Countries go by name; Colombia and the United States were not played in 2023
        var countries = d.mix().get(3).rows();
        assertThat(countries.get(0).name()).isEqualTo("Puerto Rico");
        assertThat(cell(countries.get(0), "plays").delta()).isEqualTo("+14.29");
        // Nothing to compare with: no delta at all
        Detail first = build("years", "2023", TODAY).orElseThrow();
        assertThat(first.mix()).flatExtracting(CatalogDetailService.MixTab::rows).flatExtracting(MixRow::cells)
                .allSatisfy(c -> assertThat(c.delta()).isNull());
        // In progress: compared with the same stretch of the previous period
        assertThat(build("years", "2025", LocalDate.of(2025, 2, 1)).orElseThrow().mixCompare()).isEqualTo("vs 2024 to date");
    }

    @Test
    void riverSplitsEverySliceByTheTopValuesOfEachCatalog() {
        Detail d = build("years", "2024", TODAY).orElseThrow();
        // A river per Across step, catalog and measure
        assertThat(d.rivers()).hasSize(2 * 4 * 5);
        assertThat(d.rivers().stream().filter(r -> r.measure().equals("plays")).map(r -> r.step() + "/" + r.dim())).containsExactly(
                "months/genre", "months/language", "months/ethnicity", "months/country", "weeks/genre", "weeks/language",
                "weeks/ethnicity", "weeks/country");
        var genres = river(d, "months", "genre", "plays");
        // The unset genre folds into Other; months without plays fill the No plays band
        assertThat(genres.bands()).extracting(TimeframeDetailService.RiverBand::name).containsExactly("Reggaeton", "Pop", "Other", "No plays");
        assertThat(genres.bands()).extracting(TimeframeDetailService.RiverBand::share).containsExactly("78.57%", "14.29%", "7.14%", "");
        assertThat(genres.bands()).allSatisfy(b -> assertThat(b.path()).startsWith("M0.0,").doesNotContain("-0.0").endsWith(" Z"));
        assertThat(genres.slices()).hasSize(12);
        var march = genres.slices().get(2);
        assertThat(march.href()).isEqualTo("/months/2024-03");
        assertThat(march.title()).endsWith(": 14 plays · Reggaeton 78.57% · Pop 14.29% · Other 7.14%");
        assertThat(march.name()).isEqualTo("March 2024");
        assertThat(march.total()).isEqualTo("14 plays");
        // Each band carries its share per slice for the hover tip; an empty month is all No plays
        assertThat(genres.bands().get(0).values().split(",")).hasSize(12);
        assertThat(genres.bands().get(0).values().split(",")[2]).isEqualTo("78.57");
        assertThat(genres.bands().get(3).values()).startsWith("100.00,");
        // Bands are genre violet shades on the five-band scale (AGENTS.md "Measure colours"), then the Other and empty greys
        assertThat(genres.bands()).extracting(TimeframeDetailService.RiverBand::color)
                .containsExactly(MeasureColors.shade("genre", 0, 5), MeasureColors.shade("genre", 1, 5), MeasureColors.OTHER, MeasureColors.EMPTY);
        assertThat(MeasureColors.shade("genre", 0, 5)).isEqualTo(MeasureColors.base("genre"));
        assertThat(river(d, "months", "language", "plays").bands().get(0).color()).isEqualTo(MeasureColors.base("language"));
        assertThat(genres.slices().get(0).href()).isNull();
        assertThat(genres.slices()).extracting(TimeframeDetailService.RiverSlice::label).doesNotContain("");
        // Weeks only label every few slices so the axis stays readable
        assertThat(river(d, "weeks", "genre", "plays").slices()).extracting(TimeframeDetailService.RiverSlice::label).contains("");
        // A day's river goes by hour, as its Across card
        Detail day = build("days", "2024-03-02", TODAY).orElseThrow();
        assertThat(day.rivers()).extracting(TimeframeDetailService.River::step).containsOnly("hours");
        assertThat(river(day, "hours", "genre", "plays").slices()).hasSize(24);
        assertThat(river(day, "hours", "genre", "plays").bands()).extracting(TimeframeDetailService.RiverBand::name).containsExactly("Pop", "Reggaeton", "No plays");
    }

    @Test
    void acrossAndRiverCountEveryMeasure() {
        Detail d = build("years", "2024", TODAY).orElseThrow();
        // March 2024: Bad Bunny (male, 9 plays of 8 songs on one album), Karol G (2 plays, album), Selena (2, no album),
        // Old Band (male, 1, no album)
        var march = d.steps().get(0).pills().get(2);
        assertThat(march.values()).extracting(TimeframeDetailService.PillValue::measure)
                .containsExactly("artists", "albums", "songs", "plays", "time");
        assertThat(march.values()).extracting(TimeframeDetailService.PillValue::value).startsWith("4", "2", "11", "14");
        assertThat(value(march, "artists").male()).isEqualTo("50.00");
        assertThat(value(march, "artists").maleCount()).isEqualTo("2");
        assertThat(value(march, "albums").male()).isEqualTo("50.00");
        assertThat(value(march, "songs").maleCount()).isEqualTo("9");
        assertThat(value(march, "artists").best()).isTrue();
        assertThat(march.title()).startsWith("March 2024: 4 artists · 2 albums · 11 songs · 14 plays · ");
        assertThat(d.steps().get(0).streams()).extracting(TimeframeDetailService.MeasureStream::measure)
                .containsExactly("artists", "albums", "songs", "plays", "time");

        // Artists go by the artist's own genre: Bad Bunny and Karol G Reggaeton, Selena Pop, Old Band unset
        var artists = river(d, "months", "genre", "artists");
        assertThat(artists.bands()).extracting(TimeframeDetailService.RiverBand::name).containsExactly("Reggaeton", "Pop", "Other", "No plays");
        assertThat(artists.bands()).extracting(TimeframeDetailService.RiverBand::share).containsExactly("50.00%", "25.00%", "25.00%", "");
        assertThat(artists.slices().get(2).total()).isEqualTo("4 artists");
        assertThat(artists.slices().get(2).title()).isEqualTo("March 2024: 4 artists · Reggaeton 50.00% · Pop 25.00% · Other 25.00%");
        // Albums: a month with plays but no album would fill No albums; March has two Reggaeton albums
        var albums = river(d, "months", "genre", "albums");
        assertThat(albums.bands()).extracting(TimeframeDetailService.RiverBand::name).containsExactly("Reggaeton", "No albums");
        assertThat(albums.bands().get(1).empty()).isTrue();
        assertThat(albums.slices().get(2).href()).isEqualTo("/months/2024-03");
        var songs = river(d, "months", "genre", "songs");
        assertThat(songs.slices().get(2).total()).isEqualTo("11 songs");
        var time = river(d, "months", "genre", "time");
        assertThat(time.slices().get(2).total()).endsWith(" listened");
        assertThat(time.bands().get(0).share()).isEqualTo("78.91%");
    }

    private static TimeframeDetailService.River river(Detail d, String step, String dim, String measure) {
        return d.rivers().stream().filter(r -> r.step().equals(step) && r.dim().equals(dim) && r.measure().equals(measure))
                .findFirst().orElseThrow();
    }

    private static TimeframeDetailService.PillValue value(TimeframeDetailService.Pill p, String measure) {
        return p.values().stream().filter(v -> v.measure().equals(measure)).findFirst().orElseThrow();
    }

    @Test
    void yearTalliesAndSteps() {
        Detail d = build("years", "2024", TODAY).orElseThrow();

        assertThat(d.tallies()).extracting(TimeframeDetailService.Tally::label).containsExactly("Months", "Weeks", "Days");
        var days = d.tallies().get(2);
        assertThat(days.male()).isEqualTo(3);
        assertThat(days.female()).isEqualTo(1);
        assertThat(days.note()).isEqualTo("female: 02/03");
        assertThat(d.steps()).extracting(TimeframeDetailService.Step::id).containsExactly("months", "weeks");
        assertThat(d.steps().get(0).pills()).hasSize(12);
        assertThat(value(d.steps().get(0).pills().get(2), "plays").best()).isTrue();
        assertThat(d.steps().get(0).pills().get(2).href()).isEqualTo("/months/2024-03");
        assertThat(d.steps().get(0).pills().get(0).href()).isNull();
        assertThat(d.steps().get(0).pills().get(2).values()).allSatisfy(v -> assertThat(v.male()).matches("\\d+\\.\\d{2}"));
        assertThat(value(d.steps().get(0).pills().get(0), "plays").male()).isEmpty();
        assertThat(d.byMale()).allSatisfy(p -> assertThat(p.male()).matches("\\d+\\.\\d{2}"));
        assertThat(d.byMale().get(2).male()).isEqualTo("71.43");
        assertThat(d.byMale().get(2).maleCount()).isEqualTo("10");
        assertThat(d.rhythm().hourNote()).matches("Peak hour \\d{2}:00 · \\d+ plays · \\d+\\.\\d{2}%");
        assertThat(d.rhythm().weekBands()).allSatisfy(b -> {
            assertThat(b.shareText()).matches("\\d+\\.\\d{2}");
            assertThat(b.count()).endsWith(" plays");
        });
    }

    @Test
    void yearStreaksSessionsTopListsAndArtistLifecycles() {
        Detail d = build("years", "2024", TODAY).orElseThrow();
        var streaks = d.streaks();
        assertThat(streaks.around()).isFalse();
        assertThat(streaks.streaks().get(0).days()).isEqualTo(4);
        assertThat(streaks.streaks().get(0).range()).isEqualTo("01/03/2024 → 04/03/2024");
        assertThat(streaks.streaks().get(1).days()).isEqualTo(2);
        assertThat(streaks.ticks()).anyMatch(t -> t.kind().equals("female") && t.title().startsWith("02/03/2024"));

        // The session that starts at 23:50 keeps the 00:05 play; the album run is a whole-album run
        var sessions = d.sessions();
        assertThat(sessions.count()).isEqualTo("5");
        assertThat(sessions.longest()).isEqualTo("21m");
        assertThat(sessions.longestHref()).isEqualTo("/days/2024-03-01");
        assertThat(sessions.rows()).isEmpty();
        assertThat(sessions.runs()).hasSize(1);
        assertThat(sessions.runs().get(0).title()).isEqualTo("Un Verano · Bad Bunny");
        assertThat(sessions.runs().get(0).sub()).startsWith("whole album · 8 in a row · 01/03/2024");

        var artists = d.tops().get(0);
        assertThat(artists.all()).extracting(library.service.TopLists.TopRow::name).containsExactly("Bad Bunny", "Karol G", "Selena", "Old Band");
        assertThat(artists.all()).extracting(library.service.TopLists.TopRow::gender).containsExactly("m", "f", "f", "m");
        assertThat(artists.male()).extracting(library.service.TopLists.TopRow::name).containsExactly("Bad Bunny", "Old Band");
        assertThat(artists.female()).extracting(library.service.TopLists.TopRow::name).containsExactly("Karol G", "Selena");
        assertThat(d.topNote()).isEqualTo("2 of your top 4 artists are male");
        // Column notes always count the male rows
        assertThat(artists.note()).isEqualTo("2 male in the top 10");
        assertThat(d.tops().get(1).all().get(0).sub()).isEqualTo("Bad Bunny");
        // The column titles open the lists the hero opens: the period's, whole or by gender
        assertThat(d.tops()).extracting(c -> c.links().all()).containsExactlyElementsOf(d.bars().subList(0, 3).stream().map(b -> b.href()).toList());
        assertThat(artists.links().all()).startsWith("/artists?listenedDateFrom=" + d.period().from() + "&listenedDateTo=" + d.period().to());
        assertThat(artists.links().male()).startsWith(artists.links().all()).contains("&genderMode=includes&gender=");

        var disc = d.discoveries();
        assertThat(disc.artists()).extracting(TimeframeDetailService.Discovery::name).containsExactly("Karol G", "Selena");
        assertThat(disc.artists().get(0).faded()).isTrue();
        assertThat(disc.artists().get(1).since()).isEqualTo("1");
        assertThat(disc.artists().get(1).faded()).isFalse();
        assertThat(disc.note()).isEqualTo("2 artists first played · 0 male · 2 female");
        assertThat(disc.songs()).isEmpty();

        assertThat(d.comebacks().rows()).isEmpty();
        assertThat(d.songComebacks().rows()).isEmpty();
        assertThat(d.farewells()).extracting(TimeframeDetailService.Farewell::name).containsExactlyInAnyOrder("Old Band", "Karol G");

        // Every artist, album and song row carries its thumbnail; a whole-album run shows the album cover
        assertThat(sessions.runs().get(0).img()).matches("/albums/\\d+/image\\?thumbnail=true");
        assertThat(artists.all()).allSatisfy(r -> assertThat(r.img()).isEqualTo(r.href() + "/image?thumbnail=true"));
        assertThat(d.tops().get(1).all().get(0).img()).startsWith("/albums/");
        assertThat(d.tops().get(2).all().get(0).img()).startsWith("/songs/");
        assertThat(disc.artists()).allSatisfy(x -> assertThat(x.img()).isEqualTo(x.href() + "/image?thumbnail=true"));
        assertThat(d.farewells()).allSatisfy(x -> assertThat(x.img()).isEqualTo(x.href() + "/image?thumbnail=true"));

        // 2005 is a peer like any other year; 2023 and 2005 are all male so 2024 is third by male share
        assertThat(d.byPlays()).extracting(CatalogDetailService.PeerRow::name).containsExactly("2024", "2023", "2025", "2005");
        assertThat(d.byMale()).extracting(CatalogDetailService.PeerRow::name).containsExactly("2023", "2005", "2024", "2025");
        // Month of year only adds something on a decade; a year's months are already the Across card
        assertThat(d.showMonth()).isFalse();
        assertThat(d.showWeek()).isTrue();
        assertThat(build("seasons", "2024-Spring", TODAY).orElseThrow().showMonth()).isFalse();
        assertThat(build("decades", "2020s", TODAY).orElseThrow().showMonth()).isTrue();
        // A week's days are its Across step, so Day of week goes too
        Detail week = build("weeks", "2024-W09", TODAY).orElseThrow();
        assertThat(week.showWeek()).isFalse();
        assertThat(week.showMonth()).isFalse();
    }

    @Test
    void mostPlayedByMonthOnYearsAndYearlyChartNumberOnesOnDecades() {
        // A year: one column per month, the most played album and song; the first played wins a tie
        Detail year = build("years", "2024", TODAY).orElseThrow();
        assertThat(year.numberOnes()).hasSize(12);
        var march = year.numberOnes().get(2);
        assertThat(march.href()).isEqualTo("/months/2024-03");
        assertThat(march.album().name()).isEqualTo("Un Verano");
        assertThat(march.album().plays()).isEqualTo("9");
        assertThat(march.album().img()).isEqualTo("/albums/10/image?thumbnail=true");
        assertThat(march.song().name()).isEqualTo("Track 1");
        assertThat(march.song().artist()).isEqualTo("Bad Bunny");
        assertThat(march.song().plays()).isEqualTo("2");
        assertThat(march.song().gender()).isEqualTo("m");
        assertThat(march.chartHref()).isNull();
        assertThat(march.playsSong()).isNull();
        assertThat(year.numberOnes().get(0).song()).isNull();
        assertThat(year.numberOnesNote()).isEqualTo("1 of 1 top songs male · 1 of 1 top albums male");

        // A decade: yearly chart #1s up to the current year with their plays that year, the most played for reference;
        // draft when not finalized
        jdbc.execute("INSERT INTO Chart VALUES (2, 'album', '2025', '2025-01-01', '2025-12-31', 'yearly', 0)");
        jdbc.execute("INSERT INTO ChartEntry VALUES (2, 2, 1, NULL, 20, 4)");
        Detail decade = build("decades", "2020s", TODAY).orElseThrow();
        assertThat(decade.numberOnes()).extracting(TimeframeDetailService.NumberOne::label)
                .containsExactly("2020", "2021", "2022", "2023", "2024", "2025", "2026");
        var y2024 = decade.numberOnes().get(4);
        assertThat(y2024.chartHref()).isEqualTo("/charts/yearly/2024");
        assertThat(y2024.draft()).isFalse();
        assertThat(y2024.song().name()).isEqualTo("Track 1");
        assertThat(y2024.song().plays()).describedAs("plays that year, not the chart's stored count").isEqualTo("2");
        assertThat(y2024.album()).isNull();
        assertThat(y2024.playsSong().id()).isEqualTo(y2024.song().id());
        assertThat(y2024.playsAlbum().name()).isEqualTo("Un Verano");
        var y2025 = decade.numberOnes().get(5);
        assertThat(y2025.draft()).isTrue();
        assertThat(y2025.album().name()).isEqualTo("Bichota");
        assertThat(y2025.album().gender()).isEqualTo("f");
        assertThat(y2025.song()).isNull();
        assertThat(y2025.playsSong().name()).isEqualTo("Bidi Bidi");
        assertThat(decade.numberOnes().get(3).chartHref()).isNull();
        assertThat(decade.numberOnesNote()).isEqualTo("1 of 1 song #1s male · 0 of 1 album #1s male");

        // Weeks and days have no strip
        assertThat(build("weeks", "2024-W09", TODAY).orElseThrow().numberOnes()).isEmpty();
        assertThat(build("days", "2024-03-01", TODAY).orElseThrow().numberOnes()).isEmpty();

        Document yearPage = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", year));
        assertThat(yearPage.select(".tf-n1 .dt-cap").text()).isEqualTo("Most played by month");
        assertThat(yearPage.select(".tf-n1 .tf-n1-col")).hasSize(12);
        assertThat(yearPage.select(".tf-n1 a.tf-n1-it")).hasSize(2);
        assertThat(yearPage.select(".tf-n1 .tf-n1-it.is-empty")).hasSize(22);
        assertThat(yearPage.select(".tf-n1 .tf-n1-ref")).isEmpty();
        Document decadePage = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", decade));
        assertThat(decadePage.select(".tf-n1 .dt-cap").text()).isEqualTo("Number ones by year");
        assertThat(decadePage.select(".tf-n1 .tf-n1-chart").eachText()).containsExactly("Chart", "Chart (draft)");
        assertThat(decadePage.select(".tf-n1 .tf-n1-ref")).hasSize(7);
        assertThat(decadePage.select(".tf-n1 .tf-n1-mini > span:last-child > span").eachText()).contains("Same as chart");
    }

    @Test
    void yearsShowSeasonalChartNumberOnes() {
        assertThat(build("years", "2024", TODAY).orElseThrow().seasonOnes()).describedAs("no seasonal charts").isEmpty();
        // Winter 2024 starts in December 2023; Winter 2025 belongs to the 2025 page
        play("2023-12-20 10:00", 200);
        play("2024-01-20 10:00", 200);
        play("2024-12-20 10:00", 300);
        jdbc.execute("INSERT INTO Chart VALUES (2, 'song', '2024-Winter', '2023-12-01', '2024-02-29', 'seasonal', 1),"
                + " (3, 'album', '2024-Spring', '2024-03-01', '2024-05-31', 'seasonal', 0), (4, 'song', '2025-Winter', '2024-12-01', '2025-02-28', 'seasonal', 1)");
        jdbc.execute("INSERT INTO ChartEntry VALUES (2, 2, 1, 200, NULL, 0), (3, 3, 1, NULL, 20, 0), (4, 4, 1, 300, NULL, 0)");

        Detail year = build("years", "2024", TODAY).orElseThrow();
        assertThat(year.seasonOnes()).extracting(TimeframeDetailService.NumberOne::label).containsExactly("Winter", "Spring", "Summer", "Fall");
        var winter = year.seasonOnes().get(0);
        assertThat(winter.href()).isEqualTo("/seasons/2024-Winter");
        assertThat(winter.chartHref()).isEqualTo("/charts/seasonal/2024-Winter");
        assertThat(winter.song().name()).isEqualTo("Provenza");
        assertThat(winter.song().plays()).describedAs("the December before counts").isEqualTo("2");
        assertThat(winter.album()).isNull();
        var spring = year.seasonOnes().get(1);
        assertThat(spring.draft()).isTrue();
        assertThat(spring.album().name()).isEqualTo("Bichota");
        assertThat(spring.playsAlbum().name()).isEqualTo("Un Verano");
        assertThat(year.seasonOnesNote()).isEqualTo("0 of 1 song #1s male · 0 of 1 album #1s male");
        assertThat(year.numberOnes()).describedAs("months stay").hasSize(12);
        // Only the seasons that have started, and only on years
        assertThat(build("years", "2024", LocalDate.of(2024, 3, 12)).orElseThrow().seasonOnes()).hasSize(2);
        assertThat(build("decades", "2020s", TODAY).orElseThrow().seasonOnes()).isEmpty();

        Document page = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", year));
        assertThat(page.select(".tf-n1 .dt-cap").eachText()).containsExactly("Number ones by season", "Most played by month");
        assertThat(page.select(".tf-n1").first().select(".tf-n1-chart").eachText()).containsExactly("Chart", "Chart (draft)");
        assertThat(page.select(".tf-n1").first().select(".tf-n1-ref")).hasSize(4);
        assertThat(page.select(".tf-n1").first().select(".tf-n1-lbl > a:first-child").eachText()).containsExactly("Winter", "Spring", "Summer", "Fall");
    }

    @Test
    void monthsAndSeasonsShowTheMostPlayedOfEveryWholeWeek() {
        // Week 9 runs 26/02 to 03/03: its February plays count on March's page too
        for (int i = 0; i < 3; i++) play("2024-02-27 10:0" + i, 200);
        Detail month = build("months", "2024-03", TODAY).orElseThrow();
        assertThat(month.numberOnes()).extracting(TimeframeDetailService.NumberOne::label).containsExactly(
                "26-Feb-2024 to 03-Mar-2024", "04-Mar-2024 to 10-Mar-2024", "11-Mar-2024 to 17-Mar-2024", "18-Mar-2024 to 24-Mar-2024",
                "25-Mar-2024 to 31-Mar-2024");
        assertThat(month.numberOnes()).extracting(TimeframeDetailService.NumberOne::plays)
                .containsExactly("16 plays", "1 play", "0 plays", "0 plays", "0 plays");
        assertThat(month.plays()).describedAs("the rest of the page keeps to March").isEqualTo(14);
        var first = month.numberOnes().get(0);
        assertThat(first.href()).isEqualTo("/weeks/2024-W09");
        assertThat(first.song().name()).isEqualTo("Provenza");
        assertThat(first.song().plays()).isEqualTo("5");
        assertThat(first.album().name()).isEqualTo("Un Verano");
        assertThat(first.playsSong()).isNull();
        assertThat(first.chartHref()).isNull();
        assertThat(month.numberOnes().get(1).song().name()).isEqualTo("Old Song");
        assertThat(month.numberOnes().get(1).album()).isNull();
        assertThat(month.numberOnesNote()).isEqualTo("1 of 2 song #1s male · 1 of 1 album #1s male");
        // February ends inside the same week and shows the same #1
        var february = build("months", "2024-02", TODAY).orElseThrow().numberOnes();
        assertThat(february.get(february.size() - 1)).isEqualTo(first);

        // A tie goes to the weekly chart's #1, whichever was played first
        play("2024-03-12 10:00", 100);
        play("2024-03-13 10:00", 300);
        assertThat(build("months", "2024-03", TODAY).orElseThrow().numberOnes().get(2).song().name()).isEqualTo("Track 1");
        jdbc.execute("INSERT INTO Chart VALUES (2, 'song', '2024-W11', '2024-03-11', '2024-03-17', 'weekly', 0)");
        jdbc.execute("INSERT INTO ChartEntry VALUES (2, 2, 1, 300, NULL, 1), (3, 2, 2, 100, NULL, 1)");
        assertThat(build("months", "2024-03", TODAY).orElseThrow().numberOnes().get(2).song().name()).isEqualTo("Bidi Bidi");

        var spring = build("seasons", "2024-Spring", TODAY).orElseThrow().numberOnes();
        assertThat(spring).hasSize(14);
        assertThat(spring.get(0)).isEqualTo(first);
        assertThat(spring.get(9).label()).isEqualTo("29-Apr-2024 to 05-May-2024");

        Document page = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", month));
        assertThat(page.select(".tf-n1 .dt-cap").text()).isEqualTo("Number ones by week (most played)");
        assertThat(page.select(".tf-n1 .tf-n1-lbl > a").eachText()).startsWith("26-Feb-2024 to 03-Mar-2024");
        assertThat(page.select(".tf-n1 .tf-n1-p").eachText()).startsWith("16 plays", "1 play");
        assertThat(page.select(".tf-n1 .tf-n1-ref, .tf-n1 .tf-n1-chart")).isEmpty();
        play("2024-10-02 10:00", 100);
        assertThat(DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", build("months", "2024-10", TODAY).orElseThrow()))
                .select(".tf-n1 .tf-n1-lbl > a").eachText()).startsWith("30-Sep-2024 to 06-Oct-2024", "07-Oct-2024 to 13-Oct-2024");
    }

    @Test
    void dayPageAdaptsEverySection() {
        Detail d = build("days", "2024-03-01", TODAY).orElseThrow();
        assertThat(d.plays()).isEqualTo(9);
        assertThat(d.eyebrow()).isEqualTo("Day · Friday");
        assertThat(d.sub()).isEqualTo("First play 20:00 · last play 23:50");
        assertThat(d.bars()).hasSize(8);
        assertThat(d.bars().get(7).value()).isEqualTo("8");
        assertThat(d.bars().get(7).href()).contains("releaseDateFrom=01/03/2024&releaseDateTo=01/03/2024");
        assertThat(d.tallies()).extracting(TimeframeDetailService.Tally::label).containsExactly("Sessions", "Hours");
        assertThat(d.tallies().get(0).note()).isEqualTo("female: 23:50 – 00:05");
        assertThat(d.steps().get(0).id()).isEqualTo("hours");
        assertThat(d.steps().get(0).pills()).hasSize(24);
        assertThat(d.sessionStrip()).hasSize(2);
        assertThat(d.sessions().rows()).extracting(TimeframeDetailService.SessionRow::range).containsExactly("20:00 – 20:21", "23:50 – 00:05");

        var listen = d.streaks().streaks().get(0);
        assertThat(d.streaks().around()).isTrue();
        assertThat(listen.label()).isEqualTo("Listening streak · 4 days");
        assertThat(listen.note()).isEqualTo("This day is day 1");
        assertThat(d.standing()).extracting(TimeframeDetailService.Standing::label).containsExactly("of 9 days by plays", "of 9 by male share");
        assertThat(d.standing().get(1).note()).isEqualTo("8 male plays · 88.89%");
        assertThat(d.chart()).isNull();

        assertThat(d.discoveries().artists()).extracting(TimeframeDetailService.Discovery::name).containsExactly("Karol G");
        assertThat(d.discoveries().artists().get(0).first()).isEqualTo("23:50");
        assertThat(d.discoveries().songs()).hasSize(8);
        assertThat(d.comebacks().rows()).isEmpty();
        assertThat(d.songComebacks().rows()).isEmpty();
        assertThat(d.sameDate()).extracting(TimeframeDetailService.DateBar::label).containsExactly("'24", "'25");
        assertThat(d.sameDate().get(0).self()).isTrue();
        // Same-date bars highlight the male share: 8 of 9 plays
        assertThat(d.sameDate().get(0).malePct()).isEqualTo(89);
        assertThat(d.contains()).extracting(TimeframeDetailService.NavLink::label).containsExactly("01/03/2025");
        assertThat(d.partOf()).extracting(TimeframeDetailService.NavLink::label)
                .containsExactly("2020s", "2024", "Spring 2024", "March 2024", "Week 9, 2024");
    }

    @Test
    void comebacksNeedThreeYearsAwayOnEveryPeriodType() {
        play("2027-03-04 09:00", 400);                                   // Old Band: three years to the day
        play("2028-02-29 09:00", 100);                                   // Bad Bunny: a day short of three years
        LocalDate today = LocalDate.of(2028, 6, 1);
        for (String[] p : new String[][]{{"days", "2027-03-04"}, {"weeks", TimeframePeriod.of("weeks", LocalDate.of(2027, 3, 4)).key()},
                {"months", "2027-03"}, {"seasons", "2027-Spring"}, {"years", "2027"}}) {
            Detail d = build(p[0], p[1], today).orElseThrow();
            assertThat(d.comebacks().rows()).as(p[0]).extracting(TimeframeDetailService.Comeback::name).containsExactly("Old Band");
            assertThat(d.comebacks().rows().get(0).gap()).isEqualTo("3.0 yrs");
            assertThat(d.comebacks().rows().get(0).img()).isEqualTo("/artists/4/image?thumbnail=true");
            assertThat(d.comebacks().note()).isEqualTo("1 back after 3+ years away · 1 male");
            assertThat(d.songComebacks().rows()).as(p[0]).extracting(TimeframeDetailService.Comeback::name).containsExactly("Old Song · Old Band");
        }
        assertThat(build("days", "2028-02-29", today).orElseThrow().comebacks().rows()).isEmpty();
        assertThat(build("decades", "2020s", today).orElseThrow().comebacks().rows())
                .extracting(TimeframeDetailService.Comeback::gap).containsExactly("18.3 yrs");
    }

    @Test
    void songsComeBackOnTheirOwn() {
        // Bad Bunny never left, but Track 2 was away since 01/03/2024 and Provenza since the day after
        play("2027-05-01 09:00", 101);
        play("2027-05-02 09:00", 101);
        play("2027-05-02 10:00", 200);
        play("2027-05-03 09:00", 100);                                   // Track 1: last played in 2025
        LocalDate today = LocalDate.of(2028, 6, 1);
        Detail d = build("months", "2027-05", today).orElseThrow();
        assertThat(d.comebacks().rows()).extracting(TimeframeDetailService.Comeback::name).containsExactly("Karol G");
        assertThat(d.songComebacks().note()).isEqualTo("2 back after 3+ years away · 1 male");
        assertThat(d.songComebacks().rows()).extracting(TimeframeDetailService.Comeback::name)
                .containsExactly("Track 2 · Bad Bunny", "Provenza · Karol G");
        var track2 = d.songComebacks().rows().get(0);
        assertThat(track2.sub()).isEqualTo("last 01/03/2024 → back 01/05/2027");
        assertThat(track2.plays()).isEqualTo("2");
        assertThat(track2.gender()).isEqualTo("m");
        assertThat(track2.href()).isEqualTo("/songs/101");
        assertThat(track2.img()).isEqualTo("/songs/101/cover?thumbnail=true");

        Document page = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", d));
        assertThat(page.select(".tf-back .dt-cap").eachText()).containsExactly("Artist comebacks", "Song comebacks");
        assertThat(page.select(".tf-back").last().select("a.tf-cb").eachAttr("href")).containsExactly("/songs/101", "/songs/200");

        // Combined, Track 2 counts as the version of Track 1 that was still being played
        jdbc.execute("CREATE TABLE song_link_group_member (group_id INTEGER, song_id INTEGER)");
        jdbc.execute("INSERT INTO song_link_group_member VALUES (1, 100), (1, 101)");
        AppConfigService config = mock(AppConfigService.class);
        when(config.isCombineLinkedSongsEnabled()).thenReturn(true);
        service.setAppConfigService(config);
        assertThat(build("months", "2027-05", today).orElseThrow().songComebacks().rows())
                .extracting(TimeframeDetailService.Comeback::name).containsExactly("Provenza · Karol G");
    }

    @Test
    void albumsComeBackWhenHeardInFullAfterTheConfiguredYears() {
        jdbc.execute("ALTER TABLE Song ADD COLUMN album_added_date TEXT");
        AppConfigService config = mock(AppConfigService.class);
        when(config.getAlbumFullListenConfig()).thenReturn(new AppConfigService.AlbumFullListenConfig(0, 0, 0, 0, 0, 0));
        when(config.getAlbumComebackYears()).thenReturn(5);
        service.setAppConfigService(config);
        service.setFullListenCalculator(new AlbumFullListenCalculator(jdbc, config));
        // Un Verano: in full on 01/03/2024, a few songs in 2027, in full again five years later and once more right after
        play("2027-06-01 10:00", 100);
        for (String day : List.of("2029-03-01", "2029-03-02")) {
            for (int i = 0; i < 8; i++) play(day + " 10:" + String.format("%02d", i * 3), 100 + i);
        }
        LocalDate today = LocalDate.of(2031, 1, 1);
        for (String[] p : new String[][]{{"days", "2029-03-01"}, {"months", "2029-03"}, {"years", "2029"}}) {
            Detail d = build(p[0], p[1], today).orElseThrow();
            assertThat(d.albumComebacks().note()).as(p[0]).isEqualTo("1 back after 5+ years without a full listen · 1 male");
            var row = d.albumComebacks().rows().get(0);
            assertThat(row.name()).isEqualTo("Un Verano · Bad Bunny");
            assertThat(row.gap()).isEqualTo("5.0 yrs");
            assertThat(row.sub()).startsWith("last 01/03/2024 → back 01/03/2029");
            assertThat(row.gender()).isEqualTo("m");
            assertThat(row.href()).isEqualTo("/albums/10");
            assertThat(row.img()).isEqualTo("/albums/10/image?thumbnail=true");
        }
        Detail month = build("months", "2029-03", today).orElseThrow();
        assertThat(month.albumComebacks().rows().get(0).plays()).isEqualTo("16");
        Document page = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", month));
        assertThat(page.select(".tf-back .dt-cap").eachText()).contains("Album comebacks");

        // A first full listen, a few songs or a listen soon after the last one is no comeback
        assertThat(build("days", "2024-03-01", today).orElseThrow().albumComebacks().rows()).isEmpty();
        assertThat(build("months", "2027-06", today).orElseThrow().albumComebacks().rows()).isEmpty();
        assertThat(build("days", "2029-03-02", today).orElseThrow().albumComebacks().rows()).isEmpty();
        // Both listens inside the decade: only the wait from before the period counts, as for artists and songs
        assertThat(build("decades", "2020s", today).orElseThrow().albumComebacks().rows()).isEmpty();
        // Started the night before: it counts on the day it ended
        for (int i = 0; i < 8; i++) play(i < 7 ? "2035-01-01 23:" + (30 + i * 3) : "2035-01-02 00:05", 100 + i);
        LocalDate later = LocalDate.of(2036, 1, 1);
        assertThat(build("days", "2035-01-01", later).orElseThrow().albumComebacks().rows()).isEmpty();
        assertThat(build("days", "2035-01-02", later).orElseThrow().albumComebacks().rows())
                .extracting(TimeframeDetailService.Comeback::sub).containsExactly("last 02/03/2029 → back 02/01/2035 · 00:05");
        assertThat(build("decades", "2030s", later).orElseThrow().albumComebacks().rows())
                .extracting(TimeframeDetailService.Comeback::sub).containsExactly("last 02/03/2029 → back 02/01/2035");
        when(config.getAlbumComebackYears()).thenReturn(6);
        assertThat(build("months", "2029-03", today).orElseThrow().albumComebacks().rows()).isEmpty();
    }

    @Test
    void inProgressPeriodsProjectAndHoldBackFarewells() {
        Detail d = build("years", "2024", LocalDate.of(2024, 3, 3)).orElseThrow();
        assertThat(d.inProgress()).isTrue();
        assertThat(d.eyebrow()).isEqualTo("Year · in progress");
        assertThat(d.next()).isNull();
        assertThat(d.bars()).extracting(HeroBar::label).doesNotContain("Projected", "Per day");
        assertThat(d.farewells()).isEmpty();
        assertThat(d.discoveries().showSince()).isFalse();
        assertThat(d.sub()).isEqualTo("01/01/2024 – today 03/03/2024 · day 63 of 366");
        assertThat(d.standing().get(0).label()).isEqualTo("of 4 years by plays so far");

        assertThat(build("years", "2030", TODAY)).isEmpty();
        assertThat(build("weeks", "nope", TODAY)).isEmpty();
    }

    @Test
    void pagesRenderTheAgreedSectionOrder() {
        Document year = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", build("years", "2024", TODAY).orElseThrow()));
        assertThat(year.select(".tf-page").hasClass("gender-male")).isTrue();
        assertThat(year.select(".cd-hero h1").text()).isEqualTo("2024");
        assertThat(year.select(".cd-hero .cd-bars > .cd-bar")).hasSize(8);
        assertThat(year.select(".cd-bar-track")).hasSize(8);
        assertThat(year.select(".cd-gender, .tf-tiles")).isEmpty();
        assertThat(year.select(".cd-standing .cd-stand b").eachText()).containsExactly("#1", "#3");
        assertThat(year.select(".cd-standing .cd-stand.is-top")).hasSize(2);
        assertThat(year.select(".tf-top a.tf-chart").attr("href")).isEqualTo("/charts/yearly/2024");
        assertThat(year.select(".tf-page > *").eachAttr("class")).containsSubsequence("dt-card cd-card cd-mix",
                "dt-card cd-card tf-across", "dt-card cd-card tf-river", "dt-card cd-card tf-won", "tf-two", "dt-card cd-card tf-top",
                "dt-card cd-card tf-nk", "dt-card cd-card tf-disc", "tf-two", "dt-card cd-card cd-peers", "dt-card cd-card cd-when");
        assertThat(year.select(".cd-mix")).describedAs("The Mix replaced the four breakdown cards").hasSize(1);
        assertThat(year.select(".cd-mix [data-cd-mix-tab]").eachText()).containsExactly("Genres", "Languages", "Ethnicities", "Countries", "Release years");
        // Every measure has its own share change column
        assertThat(year.select("[data-cd-mix-panel=genre] thead th:contains(vs 2023)").eachAttr("data-m"))
                .containsExactly("artists", "albums", "songs", "plays", "time");
        assertThat(year.select(".cd-hero .cd-bar").eachAttr("data-bar")).contains("plays", "time");
        assertThat(year.select(".cd-mix .table-scroll > table.sticky-head")).hasSize(5);
        assertThat(year.select("[data-cd-mix-panel=genre]").hasAttr("hidden")).isFalse();
        assertThat(year.select("[data-cd-mix-panel=country]").hasAttr("hidden")).isTrue();
        assertThat(year.select("[data-cd-mix-panel=genre] tbody tr")).hasSize(3);
        // Five columns per measure: value, share, male, male share and the share change
        assertThat(year.select("[data-cd-mix-panel=genre] thead th")).hasSize(26);
        assertThat(year.select("[data-cd-mix-panel=genre] thead th[data-m=plays]").eachText())
                .containsExactly("Plays", "Plays share", "Male plays", "Male plays %", "Plays share vs 2023");
        assertThat(year.select("[data-cd-mix-panel=genre] thead th[data-m=time]").last().text()).isEqualTo("Time share vs 2023");
        assertThat(year.select("[data-cd-mix-panel=genre] tbody tr").first().select("td[data-m=plays]").eachText())
                .containsExactly("11", "78.57%", "9", "81.82%", "+28.57%");
        assertThat(year.select(".cd-legend")).describedAs("Blue and pink need no legend").isEmpty();
        // The two shares views leave the counts and the share changes out
        assertThat(year.select("[data-cd-mix-panel=genre] tbody tr").first().select("td[data-m=plays][data-c]").eachText())
                .containsExactly("78.57%", "81.82%");
        // Each carries its bar: the biggest share fills it, the male share splits a full one
        assertThat(year.select("[data-cd-mix-panel=genre] tbody tr").first().select("td[data-m=plays][data-c]").eachAttr("style"))
                .containsExactly("--b:100%;--m:82%;--o:0%", "--b:100%;--m:82%;--o:0%");
        assertThat(year.select("[data-cd-mix-panel=releaseYear] tbody tr:contains(2023) td[data-m=plays][data-c]").eachAttr("style"))
                .describedAs("Nothing played, no bar").allMatch(s -> s.startsWith("--b:0%")).hasSize(2);
        // The name opens the genre page; the count and the male count open their own lists
        assertThat(year.select("[data-cd-mix-panel=genre] tbody tr").first().selectFirst("td.cd-mn > a").attr("href")).isEqualTo("/library?genre=1");
        assertThat(year.select("[data-cd-mix-panel=genre] tbody tr").first().select("td[data-m=artists] a.cd-mix-n").eachAttr("href"))
                .hasSize(2).allMatch(h -> h.startsWith("/artists?")).anyMatch(h -> h.contains("&gender=2&genderMode=includes"));
        assertThat(year.select("[data-cd-mix-panel=genre] tbody tr").first().select("td[data-m=time]").eachText())
                .startsWith("33m", "78.91%", "27m", "80.20%");
        assertThat(year.select("[data-cd-mix-panel=genre] tbody tr.is-unset td[data-m=plays]").last().hasClass("is-down")).isTrue();
        // Release years are a Mix tab only: Mix over time keeps the four catalogs
        assertThat(year.select(".tf-river [data-tf-river-dim]")).hasSize(4);
        assertThat(year.select(".tf-river [data-tf-river-step]").eachText()).containsExactly("Months", "Weeks");
        assertThat(year.select(".tf-river [data-tf-river-measure]").eachText()).containsExactly("Artists", "Albums", "Songs", "Plays", "Time");
        assertThat(year.select(".tf-river [data-tf-river-measure].is-on").text()).isEqualTo("Plays");
        assertThat(year.select("[data-tf-rv]")).hasSize(40);
        assertThat(year.select("[data-tf-rv]:not([hidden])").eachAttr("data-tf-rv")).containsExactly("genre-months-plays");
        assertThat(year.select("[data-tf-rv=genre-months-plays] .tf-rv-svg path")).hasSize(4);
        assertThat(year.select("[data-tf-rv=genre-months-plays] .tf-rv-hit a")).hasSize(1);
        assertThat(year.select("[data-tf-rv=genre-months-plays] .tf-rv-hit > *")).hasSize(12).allMatch(e -> e.hasAttr("data-name") && !e.hasAttr("title"));
        assertThat(year.select("[data-tf-rv=genre-months-plays] .tf-rv-svg path").first().attr("data-name")).isEqualTo("Reggaeton");
        assertThat(year.select("[data-tf-rv=genre-months-plays] .tf-rv-tip")).hasSize(1);
        assertThat(year.select("[data-tf-rv=genre-months-plays] .tf-rv-legend > span")).hasSize(4);
        assertThat(year.select(".tf-across [data-tf-measure]").eachText()).containsExactly("Artists", "Albums", "Songs", "Plays", "Time");
        assertThat(year.select("[data-tf-stream]")).hasSize(10);
        assertThat(year.select("[data-tf-stream]:not([hidden])").eachAttr("data-tf-stream")).containsExactly("months-plays");
        assertThat(year.select("[data-tf-pills=months] .cd-pill").first().select("[data-tf-pill]").eachAttr("data-tf-pill"))
                .containsExactly("artists", "albums", "songs", "plays", "time");
        // No how-to notes on the mix cards
        assertThat(year.select(".tf-river .cd-note, .tf-across .cd-note, .cd-mix .cd-note")).isEmpty();
        assertThat(year.select("[data-tf-pills=months] .cd-pill")).hasSize(12);
        assertThat(year.select("[data-tf-pills=weeks]").hasAttr("hidden")).isTrue();
        assertThat(year.select("[data-tf-list=all] .tf-tr")).hasSize(4 + 2 + 11);
        assertThat(year.select(".tf-tb.is-f")).isNotEmpty();
        assertThat(year.select(".tf-run").attr("href")).isEqualTo("/days/2024-03-01");
        assertThat(year.select(".tf-bye .tf-cb")).hasSize(2);
        assertThat(year.select(".cd-when .dp-wk")).hasSize(1);
        assertThat(year.select(".cd-when .dp-moy:not(.dp-wk)")).isEmpty();
        // Hours and weekdays share one row when there is no month panel
        assertThat(year.select(".cd-when-grid.is-pair")).hasSize(1);
        // Shares come with the count behind them
        assertThat(year.select(".cd-bar-pc .is-m").first().text()).matches("\\d+\\.\\d{2}%");
        assertThat(year.select("[data-tf-pills=months] .cd-pill .tf-pm").eachText()).anyMatch(t -> t.endsWith(" male"));

        Document week = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", build("weeks", "2024-W09", TODAY).orElseThrow()));
        assertThat(week.select(".cd-when .dp-hours")).hasSize(1);
        assertThat(week.select(".cd-when .dp-moy")).isEmpty();
        assertThat(week.select(".cd-when-grid.is-pair")).isEmpty();

        Document day = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", build("days", "2024-03-01", TODAY).orElseThrow()));
        assertThat(day.select(".tf-sameday .tf-otd a")).hasSize(2);
        assertThat(day.select(".tf-strip span")).hasSize(2);
        assertThat(day.select(".tf-sessions .tf-ss")).hasSize(2);
        assertThat(day.select(".cd-when, .cd-peers")).isEmpty();
        assertThat(day.select(".tf-bye")).isEmpty();
    }

    @Test
    void releaseYearsAreTheLastMixTab() {
        var tab = build("years", "2024", TODAY).orElseThrow().mix().get(4);
        assertThat(tab.id()).isEqualTo("releaseYear");
        // Provenza has its own 2024 date on a 2023 album: the song counts in 2024, the album in 2023
        assertThat(tab.rows()).extracting(MixRow::name).containsExactlyInAnyOrder("2024", "2023", "Not set");
        MixRow y2024 = tab.rows().get(0);
        assertThat(y2024.name()).isEqualTo("2024");
        assertThat(y2024.cells()).extracting(MixCell::raw).startsWith(3L, 1L, 10L, 13L);
        MixRow y2023 = tab.rows().stream().filter(r -> r.name().equals("2023")).findFirst().orElseThrow();
        assertThat(y2023.cells()).extracting(MixCell::raw).containsExactly(0L, 1L, 0L, 0L, 0L);
        assertThat(cell(y2024, "artists").href()).isNull();
        assertThat(cell(y2024, "songs").href()).isEqualTo("/songs?listenedDateFrom=2024-01-01&listenedDateTo=2024-12-31&periodLabel=2024"
                + "&releaseDateMode=between&releaseDateFrom=01/01/2024&releaseDateTo=31/12/2024&view=table");
        // Nothing from 2024 was played in 2023 except Track 1: half of that year's plays
        assertThat(cell(y2024, "plays").delta()).isEqualTo("+42.86");
    }

    @Test
    void newVsKnownJudgesEveryPlayOnItsOwnDay() {
        // 2024: Karol G, Selena and Old Band (first played in 2023) are new artists; Un Verano came out that year, so even
        // Track 1, first played in 2005, is a new song
        assertThat(newVsKnown("years", "2024")).containsExactly("artists 35.71%", "songs 64.29%");
        // 2023: Track 1's 2024 release is still ahead, so it is an old song
        assertThat(newVsKnown("years", "2023")).containsExactly("artists 50.00%", "known 50.00%");
        assertThat(newVsKnown("decades", "2020s")).containsExactly("artists 38.89%", "songs 55.56%", "known 5.56%");
        assertThat(newVsKnown("years", "2022")).isEmpty();

        // An artist is new for 2 years after its first play, then its songs go by their own dates
        play("2026-03-02 10:00", 300);
        play("2026-03-03 10:00", 300);
        play("2026-06-02 10:00", 300);
        assertThat(newVsKnown("days", "2026-03-02")).containsExactly("artists 100.00%");
        assertThat(newVsKnown("days", "2026-03-03")).containsExactly("songs 100.00%");
        assertThat(newVsKnown("days", "2026-06-02")).containsExactly("known 100.00%");
        // A song is new for 2 years after its release...
        play("2026-03-01 10:00", 100);
        play("2026-03-04 10:00", 100);
        assertThat(newVsKnown("days", "2026-03-01")).containsExactly("songs 100.00%");
        assertThat(newVsKnown("days", "2026-03-04")).containsExactly("known 100.00%");
        // ...or for a year after its first play, however old it is
        jdbc.execute("INSERT INTO Song (id, artist_id, name, length_seconds, release_date) VALUES (110, 1, 'Classic', 180, '1999-01-01')");
        play("2025-07-01 10:00", 110);
        play("2026-07-01 10:00", 110);
        play("2026-07-02 10:00", 110);
        assertThat(newVsKnown("days", "2025-07-01")).containsExactly("songs 100.00%");
        assertThat(newVsKnown("days", "2026-07-01")).containsExactly("songs 100.00%");
        assertThat(newVsKnown("days", "2026-07-02")).containsExactly("known 100.00%");
    }

    @Test
    void newVsKnownCardIsOnlyThePeriodsBar() {
        Document doc = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", build("years", "2024", TODAY).orElseThrow()));
        assertThat(doc.select(".tf-nk-bar")).hasSize(1);
        assertThat(doc.select(".tf-nk-bar > span").eachText()).containsExactly("35.71%", "64.29%");
        assertThat(doc.select(".tf-nk-bar > span").get(0).attr("title")).isEqualTo("New artists: 5 plays · 35.71%");
        assertThat(doc.select(".tf-nk-key > span")).hasSize(3);
        assertThat(doc.select(".tf-nk a")).isEmpty();
        Document empty = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", build("years", "2022", TODAY).orElseThrow()));
        assertThat(empty.select(".tf-nk")).isEmpty();
    }

    @Test
    void newVsKnownColumnOfTheListsMatchesEveryPeriodsPage() {
        // 2025 starts on a Wednesday, so 01/01/2025 belongs to the last week of 2024; plus a leap day in Winter
        play("2024-12-31 23:50", 300);
        play("2025-01-01 10:00", 100);
        play("2024-02-29 10:00", 400);
        TimeframeService lists = new TimeframeService(jdbc);
        for (String type : List.of("days", "weeks", "months", "seasons", "years", "decades")) {
            List<TimeframeCardDTO> cards = cards(lists, type, null);
            assertThat(cards).as(type).anySatisfy(card -> assertThat(card.getNewVsKnown()).isNotEmpty());
            for (TimeframeCardDTO card : cards) {
                build(type, card.getPeriodKey(), LocalDate.now()).ifPresent(page ->
                        assertThat(card.getNewVsKnown()).as(card.getPeriodKey()).isEqualTo(page.newVsKnown()));
                assertThat(card.getNewVsKnown().isEmpty()).as(card.getPeriodKey()).isEqualTo(card.getPlayCount() == 0);
            }
        }
    }

    @Test
    void newVsKnownTimeBarWeighsEveryPlayByItsLength() {
        // One artist known since 2020: an old song of 5 minutes played twice and a new one of 2 minutes and a half
        jdbc.update("DELETE FROM Play");
        jdbc.execute("INSERT INTO Song (id, artist_id, name, length_seconds) VALUES (120, 1, 'Old', 300), (121, 1, 'New', 150), (122, 1, 'No length', NULL)");
        play("2020-01-01 10:00", 120);
        play("2025-03-03 10:00", 120);
        play("2025-03-03 11:00", 120);
        play("2025-03-03 12:00", 121);
        play("2025-03-04 12:00", 122);
        TimeframeService lists = new TimeframeService(jdbc);

        assertThat(cards(lists, "days", "03/03/2025")).singleElement().satisfies(card -> {
            assertThat(card.getNewVsKnown()).extracting(p -> p.kind() + " " + p.share()).containsExactly("songs 33.33%", "known 66.67%");
            assertThat(card.getNewVsKnownTime()).extracting(p -> p.kind() + " " + p.share()).containsExactly("songs 20.00%", "known 80.00%");
            assertThat(card.getNewVsKnownTime().get(1).title()).isEqualTo("Songs you knew: 10m · 80.00%");
        });
        // Plays without a known length have no time to split
        assertThat(cards(lists, "days", "04/03/2025")).singleElement().satisfies(card -> {
            assertThat(card.getNewVsKnown()).hasSize(1);
            assertThat(card.getNewVsKnownTime()).isEmpty();
        });
    }

    @Test
    void topColumnsAndMaleDaysCountTheNewestDayOnThePage() {
        // One male play, on the last day of the only period on the page; 2020 is a leap year
        Map<String, String> lastDays = Map.of("days", "2020-02-29", "weeks", "2020-06-07", "months", "2020-02-29",
                "seasons", "2020-02-29", "years", "2020-12-31", "decades", "2019-12-31");
        TimeframeService lists = new TimeframeService(jdbc);
        lastDays.forEach((type, day) -> {
            jdbc.update("DELETE FROM Play");
            play(day + " 23:30", 400);
            LocalDate last = LocalDate.parse(day);
            assertThat(cards(lists, type, last.format(DateTimeFormatter.ofPattern("dd/MM/yyyy")))).as(type).singleElement().satisfies(card -> {
                assertThat(card.getListenedDateTo()).isEqualTo(day);
                assertThat(card.getWinningGenderName()).isEqualTo("Male");
                assertThat(card.getWinningCountry()).isEqualTo("Mexico");
                if (!"days".equals(type)) assertThat(card.getMaleDays()).isEqualTo(1);
            });
        });
    }

    @Test
    void weekAcrossNewYearIsOneRowWithAllItsDays() {
        // Monday 30/12/2024 female, Tuesday male, then a male January: with only December it was a 1-1 tie, Male Days 1
        jdbc.update("DELETE FROM Play");
        play("2024-12-30 10:00", 300);
        play("2024-12-31 10:00", 400);
        for (String day : List.of("2025-01-01", "2025-01-02", "2025-01-05")) play(day + " 10:00", 400);
        TimeframeService lists = new TimeframeService(jdbc);

        assertThat(cards(lists, "weeks", null)).filteredOn(card -> card.getPlayCount() > 0).singleElement().satisfies(this::isWholeNewYearWeek);
        // A filter takes the list down another path, which used to split the week in two rows
        List<TimeframeCardDTO> male = lists.getTimeframeCardsWithCount("weeks",
                List.of(2), "includes", null, null, null, null, null, null, null, null,
                null, null, null, null, null, null, null, null, null, null,
                null, null, null, null, null, null, null, null, null, null,
                null, null, null, null, "plays", "desc", 0, 50).getTimeframes();
        assertThat(male).singleElement().satisfies(this::isWholeNewYearWeek);
        // The first play in January still lists its week, which starts in December
        jdbc.update("DELETE FROM Play WHERE play_date < '2025-01-01'");
        assertThat(cards(lists, "weeks", null)).extracting(TimeframeCardDTO::getPeriodKey).contains("2024-W53");
    }

    private void isWholeNewYearWeek(TimeframeCardDTO card) {
        assertThat(card.getPeriodKey()).isEqualTo("2024-W53");
        assertThat(card.getPeriodDisplayName()).isEqualTo("Dec 30 - Jan 5, 2025");
        assertThat(card.getListenedDateTo()).isEqualTo("2025-01-05");
        assertThat(card.getPlayCount()).isEqualTo(5);
        // Old Band and Selena, each once even though Old Band plays on both sides of New Year
        assertThat(card.getArtistCount()).isEqualTo(2);
        assertThat(card.getSongCount()).isEqualTo(2);
        assertThat(card.getMaleDays()).isEqualTo(4);
        assertThat(card.getWinningGenderName()).isEqualTo("Male");
        assertThat(card.getWinningCountry()).isEqualTo("Mexico");
    }

    /** The first page of a list, or only the periods holding {@code date} (dd/MM/yyyy). */
    private static List<TimeframeCardDTO> cards(TimeframeService lists, String type, String date) {
        return lists.getTimeframeCardsWithCount(type,
                null, null, null, null, null, null, null, null, null, null,
                null, null, null, null, null, null, null, null, null, null,
                null, null, null, null, null, null, null, null, null, null,
                date, date, null, null, "plays", "desc", 0, 50).getTimeframes();
    }

    private List<String> newVsKnown(String type, String key) {
        return build(type, key, TODAY).orElseThrow().newVsKnown().stream().map(p -> p.kind() + " " + p.share()).toList();
    }

    @Test
    void streaksAndSameDateNameTheirColorsWithSwatches() {
        Detail year = build("years", "2024", TODAY).orElseThrow();
        Document yearPage = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", year));
        // More than 40 days without plays are not drawn, so their swatch stays out
        assertThat(year.streaks().ticks()).noneMatch(t -> t.kind().equals("silent"));
        assertThat(yearPage.select(".tf-streaks .color-key i").eachAttr("class")).containsExactly("is-listen", "is-male", "is-female");
        assertThat(yearPage.select(".tf-streaks .color-key > span").eachText())
                .containsExactly("Listening streak (plays every day)", "Male-won streak", "Female-won day");
        assertThat(yearPage.select(".tf-disc .color-key > span").eachText()).startsWith("Plays in 2024", "Plays after it");

        Document day = DetailTemplateSupport.render("timeframes/detail", ".tf-page", Map.of("d", build("days", "2024-03-01", TODAY).orElseThrow()));
        assertThat(day.select(".tf-streaks .color-key > span").eachText()).containsExactly("This day");
        assertThat(day.select(".tf-sameday .color-key > span").eachText()).containsExactly("Male plays", "Female plays", "This day");
    }

    @Test
    void mixCountsArtistsAndAlbumsAsTheListsFilterThem() {
        var d = service.build("years", "2024", TODAY).orElseThrow();
        String played = " IN (SELECT s.artist_id FROM Play p JOIN Song s ON s.id = p.song_id"
                + " WHERE p.play_date >= '2024-01-01' AND p.play_date < '2025-01-01')";
        String playedAlbums = " IN (SELECT s.album_id FROM Play p JOIN Song s ON s.id = p.song_id"
                + " WHERE p.play_date >= '2024-01-01' AND p.play_date < '2025-01-01')";
        // Each genre row: the artists played in 2024 whose own genre it is, the albums whose album cascade it is,
        // as the row's /artists and /albums links list them
        for (MixRow row : d.mix().get(0).rows()) {
            String g = row.unset() ? "IS NULL" : "= " + row.href().substring(row.href().lastIndexOf('=') + 1);
            assertThat(cell(row, "artists").raw()).as(row.name()).isEqualTo(jdbc.queryForObject(
                    "SELECT COUNT(*) FROM Artist WHERE genre_id " + g + " AND id" + played, Long.class));
            assertThat(cell(row, "albums").raw()).as(row.name()).isEqualTo(jdbc.queryForObject(
                    "SELECT COUNT(*) FROM Album al JOIN Artist ar ON ar.id = al.artist_id WHERE COALESCE(al.override_genre_id, ar.genre_id) "
                            + g + " AND al.id" + playedAlbums, Long.class));
        }
    }

    private static MixCell cell(MixRow row, String measure) {
        return row.cells().stream().filter(c -> c.measure().equals(measure)).findFirst().orElseThrow();
    }
}
