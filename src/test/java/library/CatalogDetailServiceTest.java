package library;

import library.service.CatalogDetailService;
import library.service.CatalogDetailService.Detail;
import library.service.CatalogDetailService.MixCell;
import library.service.CatalogDetailService.MixRow;
import library.service.CatalogDetailService.HeroBar;
import library.service.CatalogDetailService.Dimension;
import library.service.CatalogFilters;
import library.service.CatalogPeriods;
import library.service.TopLists;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class CatalogDetailServiceTest {
    private SingleConnectionDataSource dataSource;
    private JdbcTemplate jdbc;
    private CatalogDetailService service;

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

        jdbc.execute("INSERT INTO Gender VALUES (1, 'Female'), (2, 'Male')");
        jdbc.execute("INSERT INTO Genre VALUES (1, 'Reggaeton'), (2, 'Pop')");
        jdbc.execute("INSERT INTO SubGenre VALUES (10, 'Trap Latino', 1), (11, 'Perreo', 1)");
        jdbc.execute("INSERT INTO Language VALUES (1, 'Spanish'), (2, 'English')");
        jdbc.execute("INSERT INTO Ethnicity VALUES (1, 'Latino')");
        jdbc.execute("INSERT INTO Artist VALUES (1, 'Bad Bunny', 2, 'Puerto Rico', 1, 1, 10, 1),"
                + " (2, 'Karol G', 1, 'Colombia', 1, 1, 11, 1), (3, 'Selena', 1, 'United States', 1, 2, NULL, 1)");
        // Selena's album is overridden to Reggaeton, one Bad Bunny song is overridden to Pop
        jdbc.execute("INSERT INTO Album VALUES (10, 1, 'Un Verano', NULL, NULL, NULL), (20, 2, 'Bichota', NULL, NULL, NULL),"
                + " (30, 3, 'Remixes', 1, NULL, NULL)");
        jdbc.execute("INSERT INTO Song VALUES (100, 1, 10, 'Titi', 200, NULL, NULL, NULL, NULL, NULL),"
                + " (101, 1, 10, 'Pop Song', 100, 2, NULL, NULL, NULL, NULL),"
                + " (200, 2, 20, 'Provenza', 180, NULL, NULL, NULL, NULL, NULL),"
                + " (300, 3, 30, 'Como La Flor Remix', 150, NULL, NULL, NULL, NULL, NULL),"
                + " (301, 3, NULL, 'Bidi Bidi', 120, NULL, NULL, NULL, NULL, NULL)");
        // Release dates: songs fall back to their album's
        jdbc.execute("ALTER TABLE Album ADD COLUMN release_date TEXT");
        jdbc.execute("ALTER TABLE Song ADD COLUMN release_date TEXT");
        jdbc.execute("UPDATE Album SET release_date = '2022-05-06' WHERE id = 10");
        jdbc.execute("UPDATE Album SET release_date = '2021-03-01' WHERE id = 20");
        jdbc.execute("UPDATE Song SET release_date = '2020-01-01' WHERE id = 101");
        jdbc.execute("UPDATE Song SET release_date = '1995-01-01' WHERE id = 301");
        for (int i = 0; i < 3; i++) play("2023-01-02 10:0" + i, 100);   // Monday, January
        play("2005-02-13 12:00", 100);                                  // initial Last.fm load, left out of the rhythm
        play("2024-06-08 22:00", 200);                                  // Saturday, June
        play("2024-06-08 22:10", 200);
        play("2024-06-09 15:00", 300);                                  // Sunday, June
        for (int i = 0; i < 4; i++) play("2024-03-01 09:0" + i, 101);   // Pop
        play("2023-05-05 09:00", 301);                                  // Pop
        service = new CatalogDetailService(jdbc);
    }

    @AfterEach
    void cleanup() {
        dataSource.destroy();
    }

    private void play(String date, int songId) {
        jdbc.update("INSERT INTO Play (play_date, song_id, account) VALUES (?, ?, 'vatito')", date, songId);
    }

    @Test
    void genreFollowsTheOverrideCascadeAndSplitsByGender() {
        Detail d = service.build(Dimension.GENRE, "1").orElseThrow();
        assertThat(d.name()).isEqualTo("Reggaeton");
        assertThat(d.typeLabel()).isEqualTo("Genre · 2 subgenres");
        assertThat(d.plays()).isEqualTo(7);
        assertThat(d.bars()).extracting(HeroBar::label).containsExactly("Artists", "Albums", "Songs", "Plays", "Time", "Avg / day");
        assertThat(d.rankLabel()).isEqualTo("#1 of 2 genres");
        assertThat(d.shareLabel()).isEqualTo("58.33% of all your plays");
        assertThat(d.shareNote()).isEqualTo("7 of 12 plays");
        assertThat(d.firstPlay()).isEqualTo("13/02/2005");
        assertThat(d.lastPlay()).isEqualTo("09/06/2024");
        assertThat(d.theme()).isEqualTo("gender-male");
        // Genre artists come from the artist's own genre, albums from the album cascade, songs from the song cascade
        assertThat(d.bars().subList(0, 3)).extracting(HeroBar::value).containsExactly("2", "3", "3");
        assertThat(d.bars().get(0).href()).isEqualTo("/artists?genre=1&genreMode=includes&view=table");
        assertThat(d.bars().get(3).value()).isEqualTo("7");
        assertThat(d.bars().get(5).split()).isNull();
        var plays = d.bars().get(3).split();
        assertThat(plays.male()).isEqualTo("4");
        assertThat(plays.female()).isEqualTo("3");
        assertThat(plays.malePct()).isEqualTo(57);
        // Shares carry two decimals and the counts behind them
        assertThat(plays.maleShare()).isEqualTo("57.14");
        assertThat(plays.title()).isEqualTo("4 male · 57.14% · 3 female · 42.86%");
        assertThat(plays.femaleShare()).isEqualTo("42.86");
        assertThat(d.bars().get(0).split().maleHref()).isEqualTo("/artists?genre=1&genreMode=includes&view=table&genderMode=includes&gender=2");
        assertThat(d.bars().get(0).split().femaleHref()).endsWith("&gender=1");
        assertThat(d.bars().get(4).split().maleHref()).isNull();
    }

    @Test
    void breakdownAndMixesSkipThePagesOwnCatalogAndKeepUnsetValues() {
        Detail d = service.build(Dimension.GENRE, "1").orElseThrow();
        // The Mix leads with the breakdown catalog, then the other catalogs
        assertThat(d.mix()).extracting(CatalogDetailService.MixTab::label).containsExactly("Subgenres", "Languages", "Countries", "Release years", "Ethnicities");
        assertThat(d.mix()).extracting(CatalogDetailService.MixTab::column).containsExactly("Subgenre", "Language", "Country", "Released", "Ethnicity");
        var breakdown = d.mix().get(0).rows();
        assertThat(breakdown).extracting(MixRow::name).containsExactly("Trap Latino", "Perreo", "Not set");
        // The name opens the value's own page; each count opens its own list, as on the overview tables
        assertThat(breakdown.get(0).href()).isEqualTo("/subgenres/10");
        assertThat(breakdown.get(0).unset()).isFalse();
        String trap = "genre=1&genreMode=includes&subgenre=10&subgenreMode=includes";
        assertThat(breakdown.get(0).cells()).extracting(MixCell::href).containsExactly(
                "/artists?" + trap + "&view=table",
                "/albums?" + trap + "&view=table",
                "/songs?" + trap + "&view=table",
                "/songs?" + trap + "&sortby=plays&sortdir=desc&view=table",
                "/songs?" + trap + "&sortby=time&sortdir=desc&view=table");
        assertThat(cell(breakdown.get(0), "artists").maleHref())
                .isEqualTo("/artists?" + trap + "&gender=2&genderMode=includes&view=table");
        // The unset row has no page of its own; its counts open the lists with the value empty
        assertThat(breakdown.get(2).href()).isNull();
        assertThat(breakdown.get(2).unset()).isTrue();
        assertThat(cell(breakdown.get(2), "albums").href()).isEqualTo("/albums?genre=1&genreMode=includes&subgenreMode=isnull&view=table");
        var countries = d.mix().get(2).rows();
        assertThat(countries).extracting(MixRow::name).containsExactly("Puerto Rico", "Colombia", "United States");
        assertThat(countries.get(0).href()).isEqualTo("/countries/Puerto%20Rico");
        assertThat(cell(countries.get(0), "songs").href())
                .isEqualTo("/songs?genre=1&genreMode=includes&country=Puerto%20Rico&countryMode=includes&view=table");
        // Every row has artists, albums, songs, plays and time, in that order
        assertThat(d.mix()).flatExtracting(CatalogDetailService.MixTab::rows).allSatisfy(r ->
                assertThat(r.cells()).extracting(MixCell::measure).containsExactly("artists", "albums", "songs", "plays", "time"));
        MixCell plays = cell(countries.get(0), "plays");
        assertThat(plays.value()).isEqualTo("4");
        assertThat(plays.share()).isEqualTo("57.14");
        // Raw values for sorting: Puerto Rico is all male, so every male share is 100
        assertThat(plays.raw()).isEqualTo(4);
        assertThat(plays.maleRaw()).isEqualTo(4);
        assertThat(countries.get(0).cells()).allSatisfy(c -> assertThat(c.maleShare()).isEqualTo(100.0));
        // Artists, albums and songs count each one once per row
        MixCell artists = cell(countries.get(0), "artists");
        assertThat(artists.raw()).isPositive();
        assertThat(artists.maleRaw()).isEqualTo(artists.raw());
        assertThat(cell(countries.get(0), "songs").raw()).isBetween(1L, 4L);
        // Each measure's bar: length against the row with the most, all of it male for Puerto Rico
        assertThat(countries).extracting(r -> cell(r, "time").bar().barPct()).contains(100);
        assertThat(cell(countries.get(0), "time").bar().malePct()).isEqualTo(100);
        assertThat(cell(countries.get(0), "time").bar().otherPct()).isZero();
        // Catalog pages are all time: nothing to compare a share with
        assertThat(d.mix()).flatExtracting(CatalogDetailService.MixTab::rows).flatExtracting(MixRow::cells).allSatisfy(c -> {
            assertThat(c.delta()).isNull();
            assertThat(c.tone()).isEmpty();
            assertThat(List.of(c.share(), c.malePct())).allMatch(v -> v.matches("\\d+\\.\\d{2}"));
            assertThat(List.of(c.value(), c.male())).doesNotContainNull();
        });

        Detail language = service.build(Dimension.LANGUAGE, "1").orElseThrow();
        assertThat(language.mix()).extracting(CatalogDetailService.MixTab::label).containsExactly("Genres", "Countries", "Release years", "Ethnicities", "Subgenres");
    }

    private static CatalogDetailService.MixTab releaseYears(Detail d) {
        return d.mix().stream().filter(t -> t.id().equals("releaseYear")).findFirst().orElseThrow();
    }

    @Test
    void releaseYearsAreATabOfTheMix() {
        var rows = releaseYears(service.build(Dimension.GENRE, "1").orElseThrow()).rows();
        // Songs by their own date, else their album's; the Selena remix has neither
        assertThat(rows).extracting(MixRow::name).containsExactly("2022", "2021", "Not set");
        assertThat(rows).extracting(r -> cell(r, "plays").raw()).containsExactly(4L, 2L, 1L);
        assertThat(rows).extracting(r -> cell(r, "albums").raw()).containsExactly(1L, 1L, 1L);
        assertThat(rows).extracting(MixRow::href).containsOnlyNulls();
        assertThat(cell(rows.get(0), "songs").href()).isEqualTo("/songs?genre=1&genreMode=includes&releaseDateMode=between"
                + "&releaseDateFrom=01/01/2022&releaseDateTo=31/12/2022&view=table");
        assertThat(cell(rows.get(2), "albums").href()).isEqualTo("/albums?genre=1&genreMode=includes&releaseDateMode=isnull&view=table");
        // The Artists list can't filter by release year; Selena is a Pop artist, so the genre page doesn't count her
        assertThat(rows).extracting(r -> cell(r, "artists").raw()).containsExactly(1L, 1L, 0L);
        assertThat(rows).allSatisfy(r -> {
            assertThat(cell(r, "artists").href()).isNull();
            assertThat(cell(r, "artists").maleHref()).isNull();
        });
        // An artist counts in every year it has a song from
        assertThat(releaseYears(service.build(Dimension.LANGUAGE, "1").orElseThrow()).rows())
                .filteredOn(r -> cell(r, "artists").maleRaw() == 1).extracting(MixRow::name).containsExactlyInAnyOrder("2020", "2022");
        // A page already on one release year has no tab for it
        assertThat(filtered(Dimension.GENRE, "1", Map.of("releaseYear", List.of("2022"))).mix())
                .extracting(CatalogDetailService.MixTab::id).doesNotContain("releaseYear");
    }

    @Test
    void periodsWonCountEveryPeriodTheCatalogWasTheMostPlayed() {
        var won = service.build(Dimension.GENRE, "1").orElseThrow().won();
        assertThat(won.tiles()).extracting(t -> t.label() + " " + t.won() + "/" + t.total() + " " + t.rank())
                .containsExactly("Days 4/6 #1", "Weeks 3/5 #1", "Months 3/5 #1", "Seasons 3/5 #1", "Years 2/3 #1");
        assertThat(won.tiles().get(4).share()).isEqualTo("66.67%");
        assertThat(won.tiles()).noneMatch(CatalogPeriods.WonTile::ongoing);
        // 2005 and 2023 were won, but nothing played in between: runs count calendar periods in a row
        assertThat(won.tiles().get(4).run()).isEqualTo("1 year");
        assertThat(won.tiles().get(4).runRange()).isEqualTo("2005");
        var y2024 = won.years().get(won.years().size() - 1);
        assertThat(y2024.won()).isEqualTo(1);
        assertThat(y2024.months()).isEqualTo(2);
        assertThat(y2024.dayShare()).isEqualTo("66.67%");
        assertThat(won.rows()).extracting(r -> r.name() + " " + r.won() + " " + r.share()).containsExactly("Reggaeton 3 60.00%", "Pop 2 40.00%");
        assertThat(won.neverNote()).isNull();
    }

    @Test
    void periodsWonBreakTiesByIdAndKeepARunAliveAcrossNewYear() {
        var today = LocalDate.now();
        for (int i = 0; i < 3; i++) play(today.minusDays(i) + " 10:00", 200);
        play(today + " 11:00", 301);                                    // tied with Provenza today: the lowest genre id wins
        play("2025-12-31 10:00", 301);                                  // one week cut in two by New Year
        play("2026-01-01 10:00", 301);
        var pop = service.build(Dimension.GENRE, "2").orElseThrow().won();
        assertThat(pop.tiles().get(1).won()).isEqualTo("4");
        assertThat(pop.tiles().get(1).run()).isEqualTo("1 week");
        var days = service.build(Dimension.GENRE, "1").orElseThrow().won().tiles().get(0);
        assertThat(days.run()).isEqualTo("3 days");
        assertThat(days.ongoing()).isTrue();
        assertThat(days.runRange()).endsWith(" to now");
    }

    @Test
    void periodsWonListsEveryWinnerPastTheFirstOnesBehindMore() {
        for (int g = 3; g <= 9; g++) {
            jdbc.update("INSERT INTO Genre VALUES (?, ?)", g, "Genre " + g);
            jdbc.update("INSERT INTO Song VALUES (?, 1, 10, ?, 100, ?, NULL, NULL, NULL, NULL, NULL)", 900 + g, "Song " + g, g);
            // Genre 9 plays only in a month Genre 8 wins
            play((g == 9 ? "2010-08" : "2010-0" + g) + "-05 10:00", 900 + g);
        }
        play("2010-08-06 10:00", 908);
        var d = service.build(Dimension.GENRE, "8").orElseThrow();
        assertThat(d.won().rows()).extracting(CatalogPeriods.WonRow::name)
                .containsExactly("Reggaeton", "Pop", "Genre 3", "Genre 4", "Genre 5", "Genre 6", "Genre 7", "Genre 8");
        // The page's own row always shows
        assertThat(d.won().rows()).filteredOn(CatalogPeriods.WonRow::more).extracting(CatalogPeriods.WonRow::name)
                .containsExactly("Genre 6", "Genre 7");
        assertThat(d.won().moreCount()).isEqualTo(2);
        assertThat(d.won().neverNote()).isEqualTo("1 genre never won a month");
        Document doc = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", d));
        assertThat(doc.select(".cd-won-r[hidden][data-cd-more-row]")).describedAs("the rows the More button opens").hasSize(2);
        assertThat(doc.select("[data-cd-more-btn]").text()).isEqualTo("+ 2 more");
        assertThat(doc.select(".cd-won-r.is-self").text()).startsWith("Genre 8");

        var never = service.build(Dimension.GENRE, "9").orElseThrow().won();
        assertThat(never.tiles().get(2).rank()).isNull();
        assertThat(never.tiles().get(2).run()).isNull();
        assertThat(never.rows()).last().satisfies(r -> {
            assertThat(r.self()).isTrue();
            assertThat(r.won()).isEqualTo("0");
        });
    }

    @Test
    void numberOnesByYearAndNewPerYear() {
        Detail d = service.build(Dimension.GENRE, "1").orElseThrow();
        assertThat(d.numberOnes().note()).isEqualTo("male #1s: 2 of 3 artists · 2 of 3 albums · 2 of 3 songs");
        assertThat(d.numberOnes().years()).extracting(y -> y.label() + " " + y.artist().name() + " " + y.artist().plays())
                .containsExactly("2024 Karol G 2", "2023 Bad Bunny 3", "2005 Bad Bunny 1");
        assertThat(d.numberOnes().years().get(0).album().artist()).isEqualTo("Karol G");
        assertThat(d.numberOnes().reigns()).extracting(CatalogPeriods.Reign::title)
                .containsExactly("Bad Bunny · 2005 to 2023 · #1 2 years", "Karol G · 2024 · #1 1 year");

        // Artists and albums are the page's own (Selena is a Pop artist, her remix album is Reggaeton)
        assertThat(d.newYears()).extracting(n -> n.measure() + ": " + n.note()).containsExactly("artists: 2 new artists · 1 male · 50.00%",
                "albums: 3 new albums · 1 male · 33.33%", "songs: 3 new songs · 1 male · 33.33%");
        assertThat(d.newYears()).allSatisfy(n -> assertThat(n.bars()).hasSize(20));
        var songs2024 = d.newYears().get(2).bars().get(19);
        assertThat(songs2024.value()).isEqualTo("2");
        assertThat(songs2024.femalePct()).isEqualTo(100);
        assertThat(songs2024.malePct()).isZero();
        assertThat(songs2024.href()).isEqualTo("/songs?genre=1&genreMode=includes&firstListenedDateMode=between"
                + "&firstListenedDateFrom=01/01/2024&firstListenedDateTo=31/12/2024&view=table");
        assertThat(d.newYears().get(2).bars().get(1).value()).isEqualTo("–");
        assertThat(d.newYears().get(2).bars().get(1).href()).isNull();

        // A listen year narrows every card; what was first played before it is not new
        Detail y2023 = filtered(Dimension.LANGUAGE, "1", Map.of("listenYear", List.of("2023")));
        assertThat(y2023.numberOnes().years()).extracting(CatalogPeriods.YearOnes::label).containsExactly("2023");
        assertThat(y2023.newYears().get(0).note()).isEqualTo("1 new artist · 0 male · 0.00%");
        assertThat(y2023.won().tiles().get(2).total()).isEqualTo("2");
    }

    @Test
    void topListsCountOnlyTheCatalogsSongsAndSplitByGender() {
        Detail d = service.build(Dimension.GENRE, "1").orElseThrow();
        // Bad Bunny's Pop-overridden song stays out, Selena's Reggaeton-overridden album counts
        var artists = d.tops().get(0);
        assertThat(artists.title()).isEqualTo("Artists");
        assertThat(artists.all()).extracting(TopLists.TopRow::name).containsExactly("Bad Bunny", "Karol G", "Selena");
        assertThat(artists.all()).extracting(TopLists.TopRow::plays).containsExactly("4", "2", "1");
        assertThat(artists.all()).extracting(TopLists.TopRow::gender).containsExactly("m", "f", "f");
        assertThat(artists.all().get(0).img()).isEqualTo("/artists/1/image?thumbnail=true");
        assertThat(artists.male()).extracting(TopLists.TopRow::name).containsExactly("Bad Bunny");
        assertThat(artists.female()).extracting(TopLists.TopRow::name).containsExactly("Karol G", "Selena");
        assertThat(artists.note()).isEqualTo("1 male in the top 10");
        assertThat(d.topNote()).isEqualTo("1 of your top 3 artists are male");

        var albums = d.tops().get(1);
        assertThat(albums.all()).extracting(TopLists.TopRow::name).containsExactly("Un Verano", "Bichota", "Remixes");
        assertThat(albums.all().get(0).sub()).isEqualTo("Bad Bunny");
        assertThat(albums.all().get(0).href()).isEqualTo("/albums/10");

        var songs = d.tops().get(2);
        assertThat(songs.all()).extracting(TopLists.TopRow::name).containsExactly("Titi", "Provenza", "Como La Flor Remix");
        assertThat(songs.all().get(0).img()).isEqualTo("/songs/100/cover?thumbnail=true");
        assertThat(songs.all().get(0).barPct()).isEqualTo(100);
        assertThat(songs.all().get(2).barPct()).isEqualTo(25);
    }

    private Detail filtered(Dimension dim, String key, Map<String, List<String>> params) {
        return service.build(dim, key, CatalogFilters.from(dim, params)).orElseThrow();
    }

    @Test
    void filtersParseSeveralValuesAndIgnoreThePagesOwnCatalog() {
        CatalogFilters f = CatalogFilters.from(Dimension.LANGUAGE, Map.of("language", List.of("2"), "genre", List.of("1", " 2", "1", "x", ""),
                "country", List.of("Puerto Rico"), "gender", List.of("2")));
        assertThat(f.values()).containsOnlyKeys(Dimension.GENRE, Dimension.COUNTRY);
        assertThat(f.values().get(Dimension.GENRE)).containsExactly("1", "2");
        assertThat(f.genders()).containsExactly("2");
        assertThat(CatalogFilters.from(Dimension.GENRE, Map.of()).isEmpty()).isTrue();
        CatalogFilters years = CatalogFilters.from(null, Map.of("releaseYear", List.of("2022", "2019", "x"), "listenYear", List.of("2024")));
        assertThat(years.releaseYears()).containsExactly("2019", "2022");
        assertThat(years.listenYears()).containsExactly("2024");
        assertThat(years.values()).isEmpty();
    }

    @Test
    void filteredPageShowsOnlyTheSliceWithBothSharesAndNoRanks() {
        // Spanish + Reggaeton + Male = Bad Bunny's Titi only (his Pop-overridden song stays out)
        Detail d = filtered(Dimension.LANGUAGE, "1", Map.of("genre", List.of("1"), "gender", List.of("2")));
        assertThat(d.filtered()).isTrue();
        assertThat(d.title()).isEqualTo("Spanish · Reggaeton · Male");
        assertThat(d.plays()).isEqualTo(4);
        assertThat(d.tops().get(2).all()).extracting(TopLists.TopRow::name).containsExactly("Titi");
        assertThat(d.bars().get(3).split().female()).isEqualTo("0");
        // Measured against the page's own catalog: Spanish Reggaeton by men is a third of all Spanish plays
        assertThat(d.sliceShareLabel()).isEqualTo("33.33% of your Spanish plays");
        assertThat(d.sliceShareNote()).isEqualTo("4 of 12 plays");
        assertThat(d.shareLabel()).isEqualTo("33.33% of all your plays");
        assertThat(d.rankLabel()).isNull();
        assertThat(d.byPlays()).isEmpty();
        assertThat(d.byMale()).isEmpty();
        assertThat(d.years()).allSatisfy(y -> assertThat(y.values()).allSatisfy(v -> assertThat(v.rank()).isNull()));
        assertThat(year(d, d.years().size() - 1, "plays").title()).isEqualTo("2023: 3 plays");
        assertThat(d.firstPlay()).isEqualTo("13/02/2005");
        assertThat(d.lastPlay()).isEqualTo("02/01/2023");
        assertThat(d.rhythm().hourNote()).isEqualTo("Peak hour 10:00 · 3 plays · 100.00%");
        // Every link keeps the filters; a link that sets a catalog itself replaces that catalog's filter
        assertThat(d.bars().get(0).href())
                .isEqualTo("/artists?language=1&languageMode=includes&genre=1&genreMode=includes&gender=2&genderMode=includes&view=table");
        assertThat(d.bars().get(0).split().maleHref())
                .isEqualTo("/artists?language=1&languageMode=includes&genre=1&genreMode=includes&view=table&genderMode=includes&gender=2");
        assertThat(d.mix().get(0).label()).isEqualTo("Genres");
        assertThat(cell(d.mix().get(0).rows().get(0), "songs").href())
                .isEqualTo("/songs?language=1&languageMode=includes&gender=2&genderMode=includes&genre=1&genreMode=includes&view=table");
        assertThat(d.mix()).extracting(CatalogDetailService.MixTab::label).containsExactly("Genres", "Countries", "Release years", "Ethnicities", "Subgenres");

        Detail g = filtered(Dimension.GENRE, "1", Map.of("country", List.of("Colombia")));
        // A filtered catalog gets no Mix tab, and the genre page stops counting artists by their own genre
        assertThat(g.mix()).extracting(CatalogDetailService.MixTab::label).containsExactly("Subgenres", "Languages", "Ethnicities", "Release years");
        assertThat(g.bars().subList(0, 3)).extracting(HeroBar::value).containsExactly("1", "1", "1");
    }

    @Test
    void severalValuesOfOneCatalogMeanAnyOfThemAndChipsRemoveOneAtATime() {
        Detail d = filtered(Dimension.LANGUAGE, "1", Map.of("genre", List.of("1", "2"), "gender", List.of("1")));
        // Provenza (2) and the Selena remix (1) from Reggaeton, Bidi Bidi (1) from Pop
        assertThat(d.plays()).isEqualTo(4);
        assertThat(d.title()).isEqualTo("Spanish · Reggaeton / Pop · Female");
        assertThat(d.filterChips()).extracting(CatalogFilters.FilterChip::label).containsExactly("Reggaeton", "Pop", "Female");
        assertThat(d.filterChips()).extracting(CatalogFilters.FilterChip::removeHref)
                .containsExactly("/languages/1?genre=2&gender=1", "/languages/1?genre=1&gender=1", "/languages/1?genre=1&genre=2");
        assertThat(d.filterChips().get(2).tone()).isEqualTo("f");
        assertThat(d.clearHref()).isEqualTo("/languages/1");
        // Pickers: every other catalog plus Gender, alphabetical, without the values already picked
        assertThat(d.filterGroups()).extracting(CatalogFilters.FilterGroup::label)
                .containsExactly("Genre", "Subgenre", "Ethnicity", "Country", "Gender", "Release year", "Listen year");
        assertThat(d.filterGroups().get(0).options()).isEmpty();
        assertThat(d.filterGroups().get(1).options()).extracting(CatalogFilters.FilterOption::label).containsExactly("Perreo", "Trap Latino");
        assertThat(d.filterGroups().get(3).options()).extracting(CatalogFilters.FilterOption::label)
                .containsExactly("Colombia", "Puerto Rico", "United States");
        assertThat(d.filterGroups().get(4).options()).extracting(CatalogFilters.FilterOption::label).containsExactly("Male");
        assertThat(d.filterGroups().get(5).options()).extracting(CatalogFilters.FilterOption::label)
                .containsExactly("1995", "2020", "2021", "2022");
        // Listen years run from the first play to the last, with no gaps
        assertThat(d.filterGroups().get(6).options()).extracting(CatalogFilters.FilterOption::label)
                .hasSize(20).startsWith("2005", "2006").endsWith("2023", "2024");

        // Values that name nothing are dropped, so the page is the plain one
        Detail unknown = filtered(Dimension.LANGUAGE, "1", Map.of("genre", List.of("99"), "country", List.of("Atlantis"), "gender", List.of("7"),
                "releaseYear", List.of("1800"), "listenYear", List.of("1999")));
        assertThat(unknown.filtered()).isFalse();
        assertThat(unknown.title()).isEqualTo("Spanish");
        assertThat(unknown.rankLabel()).isNotNull();
    }

    @Test
    void releaseYearsPickSongsByTheirOwnDateElseTheAlbums() {
        Detail one = filtered(Dimension.GENRE, "1", Map.of("releaseYear", List.of("2022")));
        assertThat(one.plays()).isEqualTo(4);
        assertThat(one.tops().get(2).all()).extracting(TopLists.TopRow::name).containsExactly("Titi");
        assertThat(one.title()).isEqualTo("Reggaeton · released 2022");
        Detail two = filtered(Dimension.GENRE, "1", Map.of("releaseYear", List.of("2022", "2021")));
        assertThat(two.plays()).isEqualTo(6);
        // The lists take one date range: first to last year
        assertThat(two.bars().get(2).href()).isEqualTo("/songs?genre=1&genreMode=includes"
                + "&releaseDateMode=between&releaseDateFrom=2021-01-01&releaseDateTo=2022-12-31&view=table");
        assertThat(two.filterChips()).extracting(CatalogFilters.FilterChip::group).containsExactly("Released", "Released");
        assertThat(two.filterChips().get(0).removeHref()).isEqualTo("/genres/1?releaseYear=2022");
    }

    @Test
    void listenYearsCountOnlyThePlaysInThemAndDropSongsNotPlayedThen() {
        Detail d = filtered(Dimension.GENRE, "1", Map.of("listenYear", List.of("2024")));
        // Provenza twice and the Selena remix once in 2024; Titi only has 2005 and 2023 plays
        assertThat(d.plays()).isEqualTo(3);
        assertThat(d.tops().get(2).all()).extracting(TopLists.TopRow::name).containsExactly("Provenza", "Como La Flor Remix");
        // Artists as the Artists list counts them: by their own genre, so Selena (a Reggaeton remix, not a Reggaeton
        // artist) is left out; albums by the album cascade, songs by the song's genre
        assertThat(d.bars().subList(0, 3)).extracting(HeroBar::value).containsExactly("1", "2", "2");
        assertThat(d.firstPlay()).isEqualTo("08/06/2024");
        assertThat(d.years()).extracting(CatalogDetailService.YearPill::year).containsExactly(2024);
        assertThat(d.rhythm().weekNote()).isEqualTo("Peak day Saturday · 2 plays · 66.67%");
        assertThat(d.sliceShareLabel()).isEqualTo("42.86% of your Reggaeton plays");
        assertThat(d.bars().get(0).href()).isEqualTo("/artists?genre=1&genreMode=includes"
                + "&listenedDateFrom=2024-01-01&listenedDateTo=2024-12-31&view=table");

        Detail both = filtered(Dimension.GENRE, "1", Map.of("releaseYear", List.of("2022"), "listenYear", List.of("2023", "2024")));
        assertThat(both.plays()).isEqualTo(3);
        assertThat(both.title()).isEqualTo("Reggaeton · released 2022 · listened 2023 / 2024");
        assertThat(both.sliceShareLabel()).isEqualTo("42.86% of your Reggaeton plays");
        assertThat(both.filterChips()).extracting(CatalogFilters.FilterChip::label).containsExactly("2022", "2023", "2024");
        assertThat(both.filterChips().get(2).removeHref()).isEqualTo("/genres/1?releaseYear=2022&listenYear=2023");
    }

    @Test
    void filteredPageRendersChipsTheSliceShareAndNoRanks() {
        Detail d = filtered(Dimension.LANGUAGE, "1", Map.of("genre", List.of("1"), "gender", List.of("2")));
        Document doc = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", d));
        assertThat(doc.select(".cd-filters a.cd-chip")).hasSize(2);
        assertThat(doc.select(".cd-filters a.cd-chip.is-m").attr("href")).isEqualTo("/languages/1?genre=1");
        assertThat(doc.select(".cd-filters a.cd-fclear").attr("href")).isEqualTo("/languages/1");
        assertThat(doc.select("[data-cd-fgroup] option").eachAttr("value")).containsExactly("", "genre", "subgenre", "ethnicity", "country", "gender",
                "releaseYear", "listenYear");
        assertThat(doc.select("select[data-cd-fvals]")).allMatch(e -> e.hasAttr("hidden"));
        assertThat(doc.select(".cd-stand b").eachText()).containsExactly("33.33%", "33.33%");
        assertThat(doc.select(".cd-stand-l").first().text()).isEqualTo("of your Spanish plays");
        assertThat(doc.select(".cd-peers")).isEmpty();
        assertThat(doc.select(".cd-pill [data-cd-pill=plays] b").eachText()).noneMatch(t -> t.startsWith("#"));
        assertThat(doc.select(".tf-top .dt-cap").text()).isEqualTo("Top of Spanish · Reggaeton · Male");

        Document plain = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", service.build(Dimension.GENRE, "1").orElseThrow()));
        assertThat(plain.select(".cd-filters a.cd-chip, .cd-filters a.cd-fclear")).isEmpty();
        assertThat(plain.select("[data-cd-fgroup] option").first().text()).isEqualTo("+ Filter by catalog, gender or year");
    }

    @Test
    void yearPillTimesStayShort() {
        assertThat(CatalogDetailService.compactTime(1800)).isEqualTo("30m");
        assertThat(CatalogDetailService.compactTime(5 * 3600 + 1200)).isEqualTo("5h");
        assertThat(CatalogDetailService.compactTime(1500L * 3600)).isEqualTo("63d");
    }

    private static CatalogDetailService.YearValue year(Detail d, int i, String measure) {
        return d.years().get(i).values().stream().filter(v -> v.measure().equals(measure)).findFirst().orElseThrow();
    }

    @Test
    void yearsCarryTheRankAmongPeersAndPeersAreRankedTwoWays() {
        Detail d = service.build(Dimension.GENRE, "1").orElseThrow();
        assertThat(d.years()).hasSize(20);
        assertThat(year(d, 0, "plays").rank()).isEqualTo(1);
        assertThat(year(d, 1, "plays").rank()).isNull();
        assertThat(d.years().get(18).year()).isEqualTo(2023);
        assertThat(year(d, 18, "plays").rank()).isEqualTo(1);
        assertThat(year(d, 19, "plays").rank()).isEqualTo(2);
        // Every measure has its own yearly rank and value, so each toggle changes the pills too
        assertThat(d.years().get(18).values()).extracting(CatalogDetailService.YearValue::measure)
                .containsExactly("artists", "albums", "songs", "plays", "time");
        assertThat(year(d, 18, "plays").value()).isEqualTo("3");
        assertThat(year(d, 18, "plays").title()).endsWith("· 3 plays");
        assertThat(year(d, 18, "time").rank()).isNotNull();
        assertThat(year(d, 18, "time").title()).endsWith("listened");
        assertThat(year(d, 1, "time").rank()).isNull();
        assertThat(year(d, 1, "artists").title()).isEqualTo("2006: no artists");
        // 2024: Bad Bunny and Karol G are Reggaeton artists (Selena is Pop even with a Reggaeton album), three albums
        // by their own genre, two Reggaeton songs; Pop has more plays but fewer artists and songs
        assertThat(year(d, 19, "artists").value()).isEqualTo("2");
        assertThat(year(d, 19, "artists").rank()).isEqualTo(1);
        assertThat(year(d, 19, "artists").title()).isEqualTo("2024: #1 among genres · 2 artists");
        assertThat(year(d, 19, "albums").value()).isEqualTo("3");
        assertThat(year(d, 19, "songs").value()).isEqualTo("2");
        assertThat(year(d, 19, "songs").rank()).isEqualTo(1);
        assertThat(d.yearStreams()).extracting(CatalogDetailService.YearStream::measure)
                .containsExactly("artists", "albums", "songs", "plays", "time");
        assertThat(d.yearStreams().get(3).stream().male()).startsWith("M").endsWith("Z");
        assertThat(d.yearStreams().get(3).stream().note()).isEqualTo("Peak year 2023 with 3 plays");
        assertThat(d.yearStreams().get(1).stream().note()).isEqualTo("Peak year 2024 with 3 albums");
        assertThat(d.byPlays()).extracting(CatalogDetailService.PeerRow::name).containsExactly("Reggaeton", "Pop");
        assertThat(d.byPlays().get(0).self()).isTrue();
        // Pop is 4 of 5 male plays (80%) against Reggaeton's 57%
        assertThat(d.byMale()).extracting(CatalogDetailService.PeerRow::name).containsExactly("Pop", "Reggaeton");
        assertThat(d.byMale().get(1).rank()).isEqualTo(2);
        assertThat(d.byMale().get(0).male()).isEqualTo("80.00");
        assertThat(d.byMale().get(0).maleCount()).isEqualTo("4");
    }

    @Test
    void globalRhythmCountsEveryPlayIncludingUnmatchedOnes() {
        jdbc.update("INSERT INTO Play (play_date, song_id, account) VALUES ('2024-06-10 09:30', NULL, 'vatito')"); // Monday, unmatched
        var r = service.globalRhythm();
        assertThat(r.hourNote()).isEqualTo("Peak hour 09:00 · 6 plays · 50.00%");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::share).containsExactly(75, 25);
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::count).containsExactly("9 plays", "3 plays");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::shareText).containsExactly("75.00", "25.00");
        assertThat(r.weekNote()).isEqualTo("Peak day Friday · 5 plays · 41.67%");
        assertThat(r.monthNote()).isEqualTo("Peak month March · 4 plays · 33.33%");
        assertThat(r.excludedNote()).contains("Leaves out 1 plays from 13/02/2005");
    }

    @Test
    void rhythmSplitsWeekdaysFromTheWeekendAndLeavesOutTheInitialLoad() {
        var r = service.build(Dimension.GENRE, "1").orElseThrow().rhythm();
        assertThat(r.hourBands()).extracting(CatalogDetailService.Band::share).containsExactly(0, 50, 17, 33);
        assertThat(r.hours().get(10).best()).isTrue();
        assertThat(r.hourNote()).isEqualTo("Peak hour 10:00 · 3 plays · 50.00%");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::name).containsExactly("Weekdays", "Weekend");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::share).containsExactly(50, 50);
        assertThat(r.week()).extracting(CatalogDetailService.Bar::label).containsExactly("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun");
        assertThat(r.week().get(0).best()).isTrue();
        assertThat(r.weekNote()).isEqualTo("Peak day Monday · 3 plays · 50.00%");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::count).containsExactly("3 plays", "3 plays");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::shareText).containsExactly("50.00", "50.00");
        assertThat(r.monthBands()).extracting(CatalogDetailService.Band::name).containsExactly("Winter", "Spring", "Summer", "Fall", null);
        assertThat(r.monthBands().get(0).share()).isEqualTo(50);
        assertThat(r.monthNote()).isEqualTo("Peak month January · 3 plays · 50.00%");
        assertThat(r.excludedNote()).contains("Leaves out 1 plays from 13/02/2005");
    }

    @Test
    void subgenreCountryAndUnknownKeys() {
        Detail sub = service.build(Dimension.SUBGENRE, "10").orElseThrow();
        assertThat(sub.parentName()).isEqualTo("Reggaeton");
        assertThat(sub.parentHref()).isEqualTo("/genres/1");
        assertThat(sub.mix().get(0).label()).isEqualTo("Countries");
        Document subPage = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", sub));
        assertThat(subPage.select(".cd-eyebrow").text()).isEqualTo("Subgenre of Reggaeton");
        assertThat(subPage.select(".cd-eyebrow a").attr("href")).isEqualTo("/genres/1");

        Detail country = service.build(Dimension.COUNTRY, "Puerto Rico").orElseThrow();
        assertThat(country.plays()).isEqualTo(8);
        assertThat(country.bars().get(0).href()).isEqualTo("/artists?country=Puerto%20Rico&countryMode=includes&view=table");
        assertThat(country.byPlays().get(0).href()).isEqualTo("/countries/Puerto%20Rico");

        assertThat(service.build(Dimension.COUNTRY, "Atlantis")).isEmpty();
        assertThat(service.build(Dimension.GENRE, "99")).isEmpty();
        assertThat(service.build(Dimension.GENRE, "abc")).isEmpty();
    }

    @Test
    void pageRendersEverySection() throws Exception {
        Detail d = service.build(Dimension.GENRE, "1").orElseThrow();
        Document doc = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", d));
        assertThat(doc.select(".cd-page").hasClass("gender-male")).isTrue();
        assertThat(doc.select(".cd-hero h1").text()).isEqualTo("Reggaeton");
        // Rank and share are the standing numbers, the play dates sit under the name
        assertThat(doc.select(".cd-stand b").eachText()).containsExactly("#1", "58.33%");
        assertThat(doc.select(".cd-stand-n").eachText()).containsExactly("7 of 12 plays");
        assertThat(doc.select(".cd-stand-l").eachText()).containsExactly("of 2 genres by plays", "of all your plays");
        assertThat(doc.select(".cd-stand.is-top")).hasSize(1);
        assertThat(doc.select(".cd-hero-sub").text()).isEqualTo("First play 13/02/2005 · last play 09/06/2024");
        // Hero bars replace the tiles and the Gender breakdown card: five split bars, then Avg / day
        assertThat(doc.select(".cd-hero .cd-bar")).hasSize(6);
        assertThat(doc.select(".cd-gender, .cd-gcol, .cd-hero .cd-tile")).isEmpty();
        assertThat(doc.select(".cd-bar a.cd-bar-hd").eachAttr("href")).containsExactly(
                "/artists?genre=1&genreMode=includes&view=table", "/albums?genre=1&genreMode=includes&view=table",
                "/songs?genre=1&genreMode=includes&view=table");
        assertThat(doc.select(".cd-bar-track")).hasSize(5);
        assertThat(doc.select(".cd-bar-pc a")).hasSize(6);
        Element playsBar = doc.select(".cd-bar").get(3);
        assertThat(playsBar.select(".cd-bar-v").text()).isEqualTo("7");
        assertThat(playsBar.select(".cd-bar-pc > *").eachText()).containsExactly("57.14%", "42.86%");
        assertThat(playsBar.select(".cd-bar-track .is-m").attr("style")).isEqualTo("flex: 57 1 0");
        // The Mix: one card, a tab and a sortable table per catalog, the breakdown catalog first; no share change column
        assertThat(doc.select(".cd-mix")).hasSize(1);
        assertThat(doc.select(".cd-mix [data-cd-mix-tab]").eachText()).containsExactly("Subgenres", "Languages", "Countries", "Release years", "Ethnicities");
        // Show buttons start on Plays; each column and bar is tagged with its measure
        assertThat(doc.select(".cd-mix").attr("data-show")).isEqualTo("plays");
        assertThat(doc.select(".cd-mix [data-cd-mix-show].is-on").attr("data-cd-mix-show")).isEqualTo("plays");
        assertThat(doc.select(".cd-mix [data-cd-mix-show]").eachAttr("data-cd-mix-show"))
                .containsExactly("all", "artists", "albums", "songs", "plays", "time");
        assertThat(doc.select("[data-cd-mix-panel=subgenre] thead th[data-m=artists]").eachText())
                .containsExactly("Artists", "Artists share", "Male artists", "Male artists %");
        assertThat(doc.select("[data-cd-mix-panel=subgenre] thead th[data-m]")).hasSize(20);
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tbody tr").first().select(".cd-bbar").eachAttr("data-m"))
                .containsExactly("artists", "albums", "songs", "plays", "time");
        // The hero boxes carry the same names, so the measure shown lights its box up
        assertThat(doc.select(".cd-hero .cd-bar").eachAttr("data-bar")).contains("artists", "albums", "songs", "plays", "time");
        assertThat(doc.select(".cd-mix .table-scroll > table.sticky-head")).hasSize(5);
        assertThat(doc.select("[data-cd-mix-panel=subgenre]").hasAttr("hidden")).isFalse();
        assertThat(doc.select("[data-cd-mix-panel=language]").hasAttr("hidden")).isTrue();
        assertThat(doc.select("[data-cd-mix-panel=subgenre] thead th").first().text()).isEqualTo("Subgenre");
        assertThat(doc.select("[data-cd-mix-panel=subgenre] thead th[data-m=plays] .is-active")).hasSize(1);
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tbody tr")).hasSize(3);
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tbody tr").first().select("td")).hasSize(21);
        assertThat(doc.select(".cd-mix tbody .cd-bbar .is-m")).isNotEmpty();
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tr.is-unset").text()).contains("Not set");
        // Name to the subgenre page, songs count to its Songs table; the unset row's name is plain text
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tbody tr").first().selectFirst("td.cd-mn > a").attr("href")).isEqualTo("/subgenres/10");
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tbody tr").first().selectFirst("td[data-m=songs] a.cd-mix-n").attr("href"))
                .isEqualTo("/songs?genre=1&genreMode=includes&subgenre=10&subgenreMode=includes&view=table");
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tr.is-unset td.cd-mn > a")).isEmpty();
        assertThat(doc.select("[data-cd-stream]")).hasSize(5);
        assertThat(doc.select("[data-cd-stream]:not([hidden])").eachAttr("data-cd-stream")).containsExactly("plays");
        assertThat(doc.select(".cd-years [data-cd-measure]").eachText()).containsExactly("Artists", "Albums", "Songs", "Plays", "Time");
        assertThat(doc.select(".cd-pill [data-cd-pill=artists]")).hasSize(20).allMatch(e -> e.hasAttr("hidden"));
        assertThat(doc.select(".cd-mix .cd-note")).isEmpty();
        assertThat(doc.select(".cd-pill")).hasSize(20);
        assertThat(doc.select(".cd-pill [data-cd-pill=plays] b.is-one")).hasSize(2);
        assertThat(doc.select(".cd-pill [data-cd-pill=time]")).hasSize(20).allMatch(e -> e.hasAttr("hidden"));
        assertThat(doc.select(".cd-pill [data-cd-pill=plays]")).noneMatch(e -> e.hasAttr("hidden"));
        assertThat(doc.select(".cd-peer.is-self")).hasSize(2);
        assertThat(doc.select(".dp-hours > i")).hasSize(24);
        assertThat(doc.select(".dp-wk .dp-sband")).hasSize(2);
        assertThat(doc.select(".dp-wk > div")).hasSize(7);
        assertThat(doc.select(".dp-moy:not(.dp-wk) > div")).hasSize(12);
        // Top lists: three columns, each with All / Male / Female lists, thumbnails linked to the item
        assertThat(doc.select(".tf-top .dt-cap").text()).isEqualTo("Top of Reggaeton");
        assertThat(doc.select(".tf-top .cd-head-note").text()).isEqualTo("1 of your top 3 artists are male");
        assertThat(doc.select(".tf-top a.tf-chart")).isEmpty();
        assertThat(doc.select(".tf-three > div")).hasSize(3);
        assertThat(doc.select("[data-tf-list=all] .tf-tr")).hasSize(9);
        assertThat(doc.select("[data-tf-list=male], [data-tf-list=female]")).allMatch(e -> e.hasAttr("hidden"));
        assertThat(doc.select("[data-tf-list=all] .tf-tr").first().attr("href")).isEqualTo("/artists/1");
        assertThat(doc.select("[data-tf-list=all] .tf-tr .tf-im.is-artist.g-m img").first().attr("src"))
                .isEqualTo("/artists/1/image?thumbnail=true");
        // The Mix, then the top lists, the peers and the rhythm panels
        assertThat(doc.select(".cd-page > *").eachAttr("class")).containsSubsequence(
                "dt-card cd-card cd-mix", "dt-card cd-card cd-won", "dt-card cd-card tf-top", "dt-card cd-card cd-ones", "dt-card cd-card cd-new",
                "dt-card cd-card cd-peers", "dt-card cd-card cd-when");
        // Periods won: five tiles, a block per month with plays, every winning genre a row
        assertThat(doc.select(".cd-won-tiles .cd-tile")).hasSize(5);
        assertThat(doc.select(".cd-won-tiles .cd-tile").first().text()).isEqualTo("Days#1 4 of 6 · 66.67% 2 days longest run 08/06/2024 to 09/06/2024");
        assertThat(doc.select(".cd-won-y")).hasSize(20);
        assertThat(doc.select("a.cd-won-y")).hasSize(3);
        assertThat(doc.select("a.cd-won-y").last().select("i")).hasSize(2);
        assertThat(doc.select("a.cd-won-y").last().select("i.is-won")).hasSize(1);
        assertThat(doc.select(".cd-won-r")).hasSize(2);
        assertThat(doc.select("[data-cd-more-btn]")).isEmpty();
        // Number ones: newest year first, a tall image for the artist and a segment per reign
        assertThat(doc.select(".cd-ones .tf-n1-lbl").eachText()).containsExactly("2024", "2023", "2005");
        assertThat(doc.select(".cd-ones .tf-n1-col").first().select("a.tf-n1-it").eachAttr("href")).containsExactly("/artists/2", "/albums/20", "/songs/200");
        assertThat(doc.select(".cd-ones .tf-n1-it .tf-im.is-artist")).hasSize(3);
        assertThat(doc.select(".cd-reigns a").eachText()).containsExactly("Bad Bunny'05–'23", "Karol G'24");
        // New per year: three buttons, artists first
        assertThat(doc.select("[data-cd-new-tab]").eachText()).containsExactly("Artists", "Albums", "Songs");
        assertThat(doc.select("[data-cd-new-panel]:not([hidden])").eachAttr("data-cd-new-panel")).containsExactly("artists");
        assertThat(doc.select("[data-cd-new-panel=songs] a.cd-new-b")).hasSize(2);
        // Release years have no artists list to open: a plain count
        assertThat(doc.select("[data-cd-mix-panel=releaseYear] td[data-m=artists] a")).isEmpty();
        assertThat(doc.select("[data-cd-mix-panel=releaseYear] td[data-m=artists] b").first().text()).isEqualTo("1");
        // No tabs: everything lives on one page
        assertThat(doc.select("[role=tablist], .detail-tabs")).isEmpty();
    }

    @Test
    void mixAndHeroCountArtistsAndAlbumsAsTheListsFilterThem() {
        Detail d = service.build(Dimension.GENRE, "1").orElseThrow();
        // Hero: every artist whose own genre is Reggaeton, every album whose album cascade is, as /artists?genre=1 lists them
        assertThat(d.bars().get(0).value()).isEqualTo(String.valueOf(jdbc.queryForObject(
                "SELECT COUNT(*) FROM Artist WHERE genre_id = 1", Integer.class)));
        assertThat(d.bars().get(1).value()).isEqualTo(String.valueOf(jdbc.queryForObject(
                "SELECT COUNT(*) FROM Album al JOIN Artist ar ON ar.id = al.artist_id WHERE COALESCE(al.override_genre_id, ar.genre_id) = 1",
                Integer.class)));
        // Each subgenre row: the artists and albums its links list (genre 1 and that subgenre, at their own level)
        for (MixRow row : d.mix().get(0).rows()) {
            String sub = row.unset() ? "IS NULL" : "= " + row.href().substring(row.href().lastIndexOf('/') + 1);
            assertThat(cell(row, "artists").raw()).as(row.name()).isEqualTo(jdbc.queryForObject(
                    "SELECT COUNT(*) FROM Artist WHERE genre_id = 1 AND subgenre_id " + sub, Long.class));
            assertThat(cell(row, "albums").raw()).as(row.name()).isEqualTo(jdbc.queryForObject(
                    "SELECT COUNT(*) FROM Album al JOIN Artist ar ON ar.id = al.artist_id WHERE COALESCE(al.override_genre_id, ar.genre_id) = 1"
                            + " AND COALESCE(al.override_subgenre_id, ar.subgenre_id) " + sub, Long.class));
        }
        // The rows' artists add up to the hero's, so the shares add up to 100%
        assertThat(d.mix().get(0).rows().stream().mapToLong(r -> cell(r, "artists").raw()).sum())
                .isEqualTo(Long.parseLong(d.bars().get(0).value()));
    }

    @Test
    void mixMaleLinksSetTheGenderOnceOnAGenderSlice() {
        Detail d = filtered(Dimension.GENRE, "1", Map.of("gender", List.of("2")));
        for (MixRow row : d.mix().get(0).rows()) {
            for (MixCell c : row.cells()) {
                // A repeated gender / genderMode makes the lists drop the filter, so each link carries it once
                if (c.maleRaw() > 0) assertThat(c.maleHref().split("gender=", -1)).as(c.maleHref()).hasSize(2);
                else assertThat(c.maleHref()).isNull();
                assertThat(c.href().split("gender=", -1)).as(c.href()).hasSize(2);
            }
        }
    }

    private static MixCell cell(MixRow row, String measure) {
        return row.cells().stream().filter(c -> c.measure().equals(measure)).findFirst().orElseThrow();
    }
}
