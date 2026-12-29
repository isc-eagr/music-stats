package library;

import library.controller.CatalogDetailController;
import library.service.CatalogDetailService;
import library.service.CatalogDetailService.Detail;
import library.service.CatalogDetailService.MixCell;
import library.service.CatalogDetailService.MixRow;
import library.service.CatalogDetailService.Stand;
import library.service.CatalogDetailService.HeroBar;
import library.service.CatalogDetailService.Dimension;
import library.service.CatalogFilters;
import library.service.CatalogMeasure;
import library.service.CatalogPeriods;
import library.service.TopLists;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.springframework.ui.ExtendedModelMap;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.web.server.ResponseStatusException;

import java.time.LocalDate;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
        play("2005-02-13 12:00", 100);                                  // Sunday, February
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
        Detail d = page(Dimension.GENRE, "1");
        assertThat(d.title()).isEqualTo("Reggaeton");
        assertThat(d.typeLabel()).isEqualTo("Genre · 2 subgenres");
        assertThat(d.plays()).isEqualTo(7);
        assertThat(d.bars()).extracting(HeroBar::label).containsExactly("Artists", "Albums", "Songs", "Plays", "Time", "Avg / day");
        assertThat(d.standing()).containsExactly(new Stand("#1", "of 2 genres by plays", null, true),
                new Stand("58.33%", "of all your plays", "7 of 12 plays", false));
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
        Detail d = page(Dimension.GENRE, "1");
        // The Mix leads with the breakdown catalog, then the other catalogs
        assertThat(d.mix()).extracting(CatalogDetailService.MixTab::label).containsExactly("Subgenres", "Countries", "Ethnicities", "Languages", "Listen years", "Release years");
        assertThat(d.mix()).extracting(CatalogDetailService.MixTab::column).containsExactly("Subgenre", "Country", "Ethnicity", "Language", "Listened", "Released");
        var breakdown = d.mix().get(0).rows();
        assertThat(breakdown).extracting(MixRow::name).containsExactly("Trap Latino", "Perreo", "Not set");
        // The name adds its value to the picks; each count opens its own list, as on the overview tables
        assertThat(breakdown.get(0).href()).isEqualTo("/library?genre=1&subgenre=10");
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
        var countries = d.mix().get(1).rows();
        assertThat(countries).extracting(MixRow::name).containsExactly("Puerto Rico", "Colombia", "United States");
        assertThat(countries.get(0).href()).isEqualTo("/library?genre=1&country=Puerto%20Rico");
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

        Detail language = page(Dimension.LANGUAGE, "1");
        assertThat(language.mix()).extracting(CatalogDetailService.MixTab::label).containsExactly("Genres", "Countries", "Ethnicities", "Listen years", "Release years", "Subgenres");
    }

    private static CatalogDetailService.MixTab tab(Detail d, String id) {
        return d.mix().stream().filter(t -> t.id().equals(id)).findFirst().orElseThrow();
    }

    @Test
    void releaseYearsAreATabOfTheMix() {
        var rows = tab(page(Dimension.GENRE, "1"), "releaseYear").rows();
        // Songs by their own date, else their album's; the Selena remix has neither
        assertThat(rows).extracting(MixRow::name).containsExactly("2022", "2021", "Not set");
        assertThat(rows).extracting(r -> cell(r, "plays").raw()).containsExactly(4L, 2L, 1L);
        assertThat(rows).extracting(r -> cell(r, "albums").raw()).containsExactly(1L, 1L, 1L);
        assertThat(rows).extracting(MixRow::href).containsExactly("/library?genre=1&releaseYear=2022", "/library?genre=1&releaseYear=2021", null);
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
        assertThat(tab(page(Dimension.LANGUAGE, "1"), "releaseYear").rows())
                .filteredOn(r -> cell(r, "artists").maleRaw() == 1).extracting(MixRow::name).containsExactlyInAnyOrder("2020", "2022");
        // A page already on one release year has no tab for it
        assertThat(filtered(Dimension.GENRE, "1", Map.of("releaseYear", List.of("2022"))).mix())
                .extracting(CatalogDetailService.MixTab::id).doesNotContain("releaseYear");
    }

    @Test
    void periodsWonCountEveryPeriodTheCatalogWasTheMostPlayed() {
        var won = page(Dimension.GENRE, "1").won();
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
        var pop = page(Dimension.GENRE, "2").won();
        assertThat(pop.tiles().get(1).won()).isEqualTo("4");
        assertThat(pop.tiles().get(1).run()).isEqualTo("1 week");
        var days = page(Dimension.GENRE, "1").won().tiles().get(0);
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
        var d = page(Dimension.GENRE, "8");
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

        var never = page(Dimension.GENRE, "9").won();
        assertThat(never.tiles().get(2).rank()).isNull();
        assertThat(never.tiles().get(2).run()).isNull();
        assertThat(never.rows()).last().satisfies(r -> {
            assertThat(r.self()).isTrue();
            assertThat(r.won()).isEqualTo("0");
        });
    }

    @Test
    void numberOnesByYearAndNewPerYear() {
        Detail d = page(Dimension.GENRE, "1");
        assertThat(d.numberOnes().artistMales()).isEqualTo("2 of 3 male");
        assertThat(d.numberOnes().albumMales()).isEqualTo("2 of 3 male");
        assertThat(d.numberOnes().songMales()).isEqualTo("2 of 3 male");
        assertThat(d.numberOnes().years()).extracting(y -> y.label() + " " + y.artist().top().name() + " " + y.artist().top().plays())
                .containsExactly("2024 Karol G 2", "2023 Bad Bunny 3", "2005 Bad Bunny 1");
        assertThat(d.numberOnes().years().get(0).album().top().artist()).isEqualTo("Karol G");
        // Bars compare with the best year of the column; 2005 and 2023 share an artist but aren't years in a row
        assertThat(d.numberOnes().years()).extracting(y -> y.artist().barPct()).containsExactly(67, 100, 33);
        assertThat(d.numberOnes().years()).extracting(CatalogPeriods.YearOnes::streak).containsExactly(0, 0, 0);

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
    }

    @Test
    void numberOnesRepeatTheArtistEveryYearAndNoteTheStreakOnItsNewest() {
        // Karol G 2008 to 2010, then a year without plays, Karol G 2012 again, Bad Bunny 2013 to 2020
        for (int y = 2008; y <= 2010; y++) play(y + "-05-05 10:00", 200);
        play("2012-05-05 10:00", 200);
        for (int y = 2013; y <= 2020; y++) play(y + "-05-05 10:00", 100);
        Detail d = page(Dimension.GENRE, "1");
        assertThat(d.numberOnes().years()).filteredOn(y -> y.streak() > 0).extracting(y -> y.label() + " " + y.streak())
                .containsExactly("2020 8", "2010 3");

        Document doc = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", d));
        assertThat(doc.select(".cd-ones .cd-one-s").eachText()).containsExactly("8 years in a row", "3 years in a row");
        assertThat(doc.select(".cd-ones tbody td:nth-child(2) .tf-im.is-artist")).hasSize(15);
        assertThat(doc.select(".cd-ones tbody td:nth-child(2) b").eachText()).hasSize(15);
        // Every year is in the table; the ones after the tenth wait behind the phone's button
        assertThat(doc.select(".cd-ones tbody tr")).hasSize(15);
        assertThat(doc.select(".cd-ones .is-late")).hasSize(5);
        assertThat(doc.select("[data-cd-ones-btn]").text()).isEqualTo("+ 5 more years");
    }

    @Test
    void topListsCountOnlyTheCatalogsSongsAndSplitByGender() {
        Detail d = page(Dimension.GENRE, "1");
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

    @Test
    void topTitlesOpenTheListsWithThePagesFiltersAndTheToggledGender() {
        Detail d = page(Dimension.GENRE, "1");
        String[] lists = {"/artists?", "/albums?", "/songs?"};
        for (int i = 0; i < 3; i++) {
            var links = d.tops().get(i).links();
            assertThat(links.all()).isEqualTo(lists[i] + "genre=1&genreMode=includes&view=table");
            assertThat(links.male()).startsWith(links.all()).contains("&genderMode=includes&gender=");
            assertThat(links.female()).startsWith(links.all()).contains("&genderMode=includes&gender=").isNotEqualTo(links.male());
        }
        Document doc = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", d));
        assertThat(doc.select(".tf-th b:not([hidden]) a").eachText()).containsExactly("Artists", "Albums", "Songs");
        assertThat(doc.select(".tf-th b[data-tf-list=male][hidden] a").eachAttr("href"))
                .containsExactlyElementsOf(d.tops().stream().map(c -> c.links().male()).toList());

        // Artists have no release year, so that title stays plain text
        Detail released = filtered(Dimension.GENRE, "1", Map.of("releaseYear", List.of("2022")));
        assertThat(released.tops().get(0).links().all()).isNull();
        assertThat(released.tops().get(2).links().all()).contains("releaseDateFrom=2022-01-01&releaseDateTo=2022-12-31");
        Document plain = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", released));
        assertThat(plain.select(".tf-th b:not([hidden])").eachText()).containsExactly("Artists", "Albums", "Songs");
        assertThat(plain.select(".tf-th b:not([hidden]) a").eachText()).containsExactly("Albums", "Songs");
    }

    private Detail filtered(Dimension dim, String key, Map<String, List<String>> params) {
        return service.build(CatalogFilters.from(dim, params).with(CatalogMeasure.of(dim), key));
    }

    /** The Library page with exactly these picks. */
    private Detail library(Map<String, List<String>> params) {
        return service.build(CatalogFilters.from(null, params));
    }

    private Detail page(Dimension dim, String key) {
        return filtered(dim, key, Map.of());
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
        assertThat(d.ranked()).isFalse();
        assertThat(d.title()).isEqualTo("Reggaeton · Spanish · Male");
        assertThat(d.plays()).isEqualTo(4);
        assertThat(d.tops().get(2).all()).extracting(TopLists.TopRow::name).containsExactly("Titi");
        assertThat(d.bars().get(3).split().female()).isEqualTo("0");
        // What the picks keep of each picked measure (Titi is 4 of the 8 male plays), then of everything
        assertThat(d.standing()).containsExactly(new Stand("50.00%", "of your Male plays", "4 of 8 plays", false),
                new Stand("57.14%", "of your Reggaeton plays", "4 of 7 plays", false),
                new Stand("33.33%", "of your Spanish plays", "4 of 12 plays", false),
                new Stand("33.33%", "of all your plays", "4 of 12 plays", false));
        assertThat(d.won()).isNull();
        assertThat(d.byPlays()).isEmpty();
        assertThat(d.byMale()).isEmpty();
        assertThat(d.years()).allSatisfy(y -> assertThat(y.values()).allSatisfy(v -> assertThat(v.rank()).isNull()));
        assertThat(year(d, d.years().size() - 1, "plays").title()).isEqualTo("2023: 3 plays");
        assertThat(d.firstPlay()).isEqualTo("13/02/2005");
        assertThat(d.lastPlay()).isEqualTo("02/01/2023");
        assertThat(d.rhythm().hourNote()).isEqualTo("Peak hour 10:00 · 3 plays · 75.00%");
        // Every link keeps the filters; a link that sets a catalog itself replaces that catalog's filter
        assertThat(d.bars().get(0).href())
                .isEqualTo("/artists?genre=1&genreMode=includes&language=1&languageMode=includes&gender=2&genderMode=includes&view=table");
        assertThat(d.bars().get(0).split().maleHref())
                .isEqualTo("/artists?genre=1&genreMode=includes&language=1&languageMode=includes&view=table&genderMode=includes&gender=2");
        // Every measure with one value picked has nothing left to compare; the subgenre link keeps the picks
        assertThat(d.mix()).extracting(CatalogDetailService.MixTab::label).containsExactly("Countries", "Ethnicities", "Listen years", "Release years", "Subgenres");
        assertThat(cell(tab(d, "subgenre").rows().get(0), "songs").href()).isEqualTo("/songs?genre=1&genreMode=includes&language=1&languageMode=includes"
                + "&gender=2&genderMode=includes&subgenre=10&subgenreMode=includes&view=table");
        assertThat(tab(d, "subgenre").rows().get(0).href()).isEqualTo("/library?genre=1&subgenre=10&language=1&gender=2");

        Detail g = filtered(Dimension.GENRE, "1", Map.of("country", List.of("Colombia")));
        assertThat(g.bars().subList(0, 3)).extracting(HeroBar::value).containsExactly("1", "1", "1");
    }

    @Test
    void severalValuesOfOneMeasureMeanAnyOfThemAndTheSelectorsShowThem() {
        Detail d = filtered(Dimension.LANGUAGE, "1", Map.of("genre", List.of("1", "2"), "gender", List.of("1")));
        // Provenza (2) and the Selena remix (1) from Reggaeton, Bidi Bidi (1) from Pop
        assertThat(d.plays()).isEqualTo(4);
        assertThat(d.title()).isEqualTo("Reggaeton / Pop · Spanish · Female");
        // Two genres picked: the tab stays to compare them, and a name narrows the picks to it
        assertThat(tab(d, "genre").rows()).extracting(MixRow::name).containsExactly("Reggaeton", "Pop");
        assertThat(tab(d, "genre").rows().get(1).href()).isEqualTo("/library?genre=2&language=1&gender=1");
        assertThat(d.clearHref()).isEqualTo("/library");
        // Every measure, alphabetical, with every value and the picked ones checked
        assertThat(d.selectors()).extracting(CatalogFilters.Selector::label)
                .containsExactly("Country", "Ethnicity", "Gender", "Genre", "Language", "Listen year", "Release year", "Subgenre");
        assertThat(d.selectors()).extracting(s -> s.picked().stream().map(CatalogFilters.Option::label).toList())
                .containsExactly(List.of(), List.of(), List.of("Female"), List.of("Pop", "Reggaeton"), List.of("Spanish"), List.of(), List.of(), List.of());
        assertThat(d.selectors().get(0).options()).extracting(CatalogFilters.Option::label).containsExactly("Colombia", "Puerto Rico", "United States");
        assertThat(d.selectors().get(2).options()).extracting(o -> o.label() + " " + o.tone() + " " + o.checked())
                .containsExactly("Female f true", "Male m false");
        assertThat(d.selectors().get(2).tone()).isEqualTo("f");
        // Years newest first; listen years run from the first play to the last, with no gaps
        assertThat(d.selectors().get(6).options()).extracting(CatalogFilters.Option::label).containsExactly("2022", "2021", "2020", "1995");
        assertThat(d.selectors().get(5).options()).extracting(CatalogFilters.Option::label).hasSize(20).startsWith("2024", "2023").endsWith("2005");

        // Values that name nothing are dropped, so the page is the plain one
        Detail unknown = filtered(Dimension.LANGUAGE, "1", Map.of("genre", List.of("99"), "country", List.of("Atlantis"), "gender", List.of("7"),
                "releaseYear", List.of("1800"), "listenYear", List.of("1999")));
        assertThat(unknown.title()).isEqualTo("Spanish");
        assertThat(unknown.ranked()).isTrue();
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
        // The Artists list has no release dates to filter by
        assertThat(two.bars().get(0).href()).isNull();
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
        assertThat(d.standing()).extracting(Stand::label).containsExactly("of your Reggaeton plays", "of your plays in 2024", "of all your plays");
        assertThat(d.standing()).extracting(Stand::value).containsExactly("42.86%", "42.86%", "25.00%");
        assertThat(d.bars().get(0).href()).isEqualTo("/artists?genre=1&genreMode=includes"
                + "&listenedDateFrom=2024-01-01&listenedDateTo=2024-12-31&view=table");

        Detail both = filtered(Dimension.GENRE, "1", Map.of("releaseYear", List.of("2022"), "listenYear", List.of("2023", "2024")));
        assertThat(both.plays()).isEqualTo(3);
        assertThat(both.title()).isEqualTo("Reggaeton · released 2022 · listened 2023 / 2024");
        assertThat(both.standing()).extracting(Stand::label).containsExactly("of your Reggaeton plays", "of your plays in 2023 / 2024",
                "of your plays of 2022 releases", "of all your plays");
    }

    @Test
    void combinationRendersItsPicksAndSharesAndNoRanks() {
        Detail d = filtered(Dimension.LANGUAGE, "1", Map.of("genre", List.of("1"), "gender", List.of("2")));
        Document doc = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", d));
        assertThat(doc.select(".cs-bar .cs-sel").eachAttr("data-cs-param")).containsExactly("country", "ethnicity", "gender", "genre", "language",
                "listenYear", "releaseYear", "subgenre");
        assertThat(doc.select(".cs-sel.is-on .multi-select-chip > span").eachText()).containsExactly("Male", "Reggaeton", "Spanish");
        assertThat(doc.select(".multi-select-chip.is-m > span").eachText()).containsExactly("Male");
        assertThat(doc.select(".multi-select-chip [data-cs-remove]").eachAttr("aria-label")).containsExactly("Remove Male", "Remove Reggaeton", "Remove Spanish");
        assertThat(doc.select("[data-cs-param=genre] [data-cs-remove]").attr("data-cs-remove")).isEqualTo("1");
        assertThat(doc.select(".cs-sel.is-m").attr("data-cs-param")).isEqualTo("gender");
        assertThat(doc.select(".cs-sel:not(.is-on) .multi-select-chip")).isEmpty();
        assertThat(doc.select("#cs-genre input[type=checkbox]").eachAttr("value")).containsExactly("2", "1");
        assertThat(doc.select("#cs-genre input[checked]").eachAttr("value")).containsExactly("1");
        assertThat(doc.select(".cs-menu")).allMatch(e -> e.hasAttr("hidden"));
        assertThat(doc.select(".cs-bar a.cs-clear").attr("href")).isEqualTo("/library");
        assertThat(doc.select(".cd-crumb")).isEmpty();
        assertThat(doc.select(".cd-hero h1").text()).isEqualTo("Reggaeton · Spanish · Male");
        assertThat(doc.select(".cd-stand b").eachText()).containsExactly("50.00%", "57.14%", "33.33%", "33.33%");
        assertThat(doc.select(".cd-peers, .cd-won")).isEmpty();
        assertThat(doc.select(".cd-pill [data-cd-pill=plays] b").eachText()).noneMatch(t -> t.startsWith("#"));
        assertThat(doc.select(".tf-top .dt-cap").text()).isEqualTo("Top of Reggaeton · Spanish · Male");
    }

    @Test
    void nothingPickedIsTheWholeLibrary() {
        Detail d = library(Map.of());
        assertThat(d.title()).isEqualTo("Whole library");
        assertThat(d.selectors()).allMatch(s -> s.picked().isEmpty());
        assertThat(d.plays()).isEqualTo(12);
        assertThat(d.bars().subList(0, 4)).extracting(HeroBar::value).containsExactly("3", "3", "5", "12");
        long days = jdbc.queryForObject("SELECT julianday(MAX(date(play_date))) - julianday(MIN(date(play_date))) + 1 FROM Play WHERE song_id IS NOT NULL", Long.class);
        assertThat(d.bars().get(5).value()).isEqualTo(String.format(java.util.Locale.US, "%.1f", 12.0 / days));
        assertThat(d.bars().get(0).href()).isEqualTo("/artists?view=table");
        assertThat(d.bars().get(2).split().maleHref()).isEqualTo("/songs?view=table&genderMode=includes&gender=2");
        assertThat(d.standing()).isEmpty();
        assertThat(d.won()).isNull();
        assertThat(d.byPlays()).isEmpty();
        assertThat(d.mix()).extracting(CatalogDetailService.MixTab::label)
                .containsExactly("Genres", "Countries", "Ethnicities", "Languages", "Listen years", "Release years", "Subgenres");
        assertThat(cell(d.mix().get(0).rows().get(0), "songs").href()).isEqualTo("/songs?genre=1&genreMode=includes&view=table");
        assertThat(cell(tab(d, "releaseYear").rows().get(0), "songs").href())
                .isEqualTo("/songs?releaseDateMode=between&releaseDateFrom=01/01/2022&releaseDateTo=31/12/2022&view=table");
        assertThat(d.newYears().get(0).bars().get(0).href()).startsWith("/artists?firstListenedDateMode=between&");

        Document doc = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", d));
        assertThat(doc.select(".cs-clear, .cd-crumb, .cd-stand, .cd-peers, .cd-won")).isEmpty();
        assertThat(doc.select(".cd-page .dt-card .dt-cap").eachText()).contains("Over the years", "The mix", "Top of the library",
                "Number ones by year", "New per year", "When you play it");
    }

    @Test
    void severalMeasuresWithSeveralValuesEach() {
        // Female, Reggaeton or Pop, Colombia or the United States: Provenza, the remix (album override) and Bidi Bidi (no override)
        Detail d = library(Map.of("gender", List.of("1"), "genre", List.of("1", "2"), "country", List.of("Colombia", "United States")));
        assertThat(d.plays()).isEqualTo(4);
        assertThat(d.tops().get(2).all()).extracting(TopLists.TopRow::name).containsExactlyInAnyOrder("Provenza", "Como La Flor Remix", "Bidi Bidi");
        assertThat(d.ranked()).isFalse();
        // Two values of one measure are a combination too, and nothing may match
        assertThat(library(Map.of("genre", List.of("1", "2"))).won()).isNull();
        Detail none = library(Map.of("country", List.of("Colombia"), "gender", List.of("2")));
        assertThat(none.empty()).isTrue();
        Document doc = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", none));
        assertThat(doc.select(".cd-empty").text()).isEqualTo("Nothing matches these picks.");
        assertThat(doc.select(".cs-sel.is-on")).hasSize(2);
        assertThat(doc.select(".cd-hero, .cd-years, .cd-when")).isEmpty();
    }

    @Test
    void aGenderOrAReleaseYearAloneStandsAmongItsPeers() {
        Detail male = library(Map.of("gender", List.of("2")));
        assertThat(male.title()).isEqualTo("Male");
        assertThat(male.standing().get(0)).isEqualTo(new Stand("#1", "of 2 genders by plays", null, true));
        assertThat(male.won().tiles().get(4).won()).isEqualTo("3");
        assertThat(male.won().rows()).extracting(CatalogPeriods.WonRow::name).containsExactly("Male", "Female");
        assertThat(male.won().rows()).extracting(CatalogPeriods.WonRow::color).containsExactly("#60a5fa", "#f472b6");
        assertThat(male.byPlays()).extracting(CatalogDetailService.PeerRow::href).containsExactly("/library?gender=2", "/library?gender=1");
        assertThat(year(male, 19, "plays").rank()).isEqualTo(1);

        Detail y2022 = library(Map.of("releaseYear", List.of("2022")));
        assertThat(y2022.title()).isEqualTo("2022");
        assertThat(y2022.typeLabel()).isEqualTo("Release year");
        // Bad Bunny only: artists with a song from that year, not every artist
        assertThat(y2022.bars().get(0).value()).isEqualTo("1");
        assertThat(y2022.byPlays()).extracting(CatalogDetailService.PeerRow::name).containsExactly("2020", "2022", "2021", "1995");
        assertThat(y2022.won()).isNotNull();
        assertThat(year(y2022, 18, "artists").title()).isEqualTo("2023: #2 among release years · 1 artist");
        Document doc = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", y2022));
        assertThat(doc.select(".cd-crumb a").eachAttr("href")).containsExactly("/library", "/release-years");
        assertThat(doc.select(".cd-peers .dt-cap").text()).isEqualTo("Where 2022 sits among all 4 release years");

        // A listen year has no peers: every period in it would be its own
        Detail listened = library(Map.of("listenYear", List.of("2024")));
        assertThat(listened.title()).isEqualTo("2024");
        assertThat(listened.ranked()).isFalse();
        assertThat(listened.won()).isNull();
        assertThat(listened.byPlays()).isEmpty();
        assertThat(listened.standing()).extracting(Stand::value).containsExactly("58.33%");
    }

    @Test
    void listenYearsAreATabOfTheMix() {
        Detail d = library(Map.of());
        var rows = tab(d, "listenYear").rows();
        assertThat(rows).extracting(MixRow::name).containsExactly("2024", "2023", "2005");
        assertThat(rows).extracting(r -> cell(r, "plays").raw()).containsExactly(7L, 4L, 1L);
        // Everyone played that year, so Bad Bunny counts in all three
        assertThat(rows).extracting(r -> cell(r, "artists").raw()).containsExactly(3L, 2L, 1L);
        assertThat(rows).extracting(r -> cell(r, "songs").raw()).containsExactly(3L, 2L, 1L);
        // Shares against the page's own totals, not the sum of the rows
        assertThat(cell(rows.get(1), "artists").share()).isEqualTo("66.67");
        assertThat(cell(rows.get(0), "artists").href()).isEqualTo("/artists?listenedDateFrom=2024-01-01&listenedDateTo=2024-12-31&view=table");
        assertThat(rows.get(0).href()).isEqualTo("/library?listenYear=2024");
        assertThat(library(Map.of("listenYear", List.of("2024"))).mix()).extracting(CatalogDetailService.MixTab::id).doesNotContain("listenYear");
    }

    @Test
    void pickedYearsWithGapsAreCountedExactlyAndOpenNoList() {
        jdbc.update("INSERT INTO Album (id, artist_id, name, release_date) VALUES (40, 1, 'In Between', '2021-07-01')");
        Detail gap = library(Map.of("releaseYear", List.of("2020", "2022")));
        assertThat(gap.plays()).isEqualTo(8);
        assertThat(gap.bars().subList(0, 3)).extracting(HeroBar::value).containsExactly("1", "1", "2");
        assertThat(gap.bars()).extracting(HeroBar::href).containsOnlyNulls();
        assertThat(gap.bars().get(2).split().maleHref()).isNull();
        assertThat(tab(gap, "genre").rows()).flatExtracting(MixRow::cells).extracting(MixCell::href).containsOnlyNulls();
        assertThat(gap.newYears()).flatExtracting(CatalogPeriods.NewYears::bars).extracting(CatalogPeriods.NewBar::href).containsOnlyNulls();
        // A row of the years' own tab is one year again, so it can open its list
        assertThat(cell(tab(gap, "releaseYear").rows().get(0), "songs").href()).startsWith("/songs?releaseDateMode=between");
        assertThat(library(Map.of("listenYear", List.of("2023", "2005"))).bars().get(2).href()).isNull();
        assertThat(library(Map.of("listenYear", List.of("2024", "2023"))).bars().get(2).href())
                .isEqualTo("/songs?listenedDateFrom=2023-01-01&listenedDateTo=2024-12-31&view=table");
    }

    @Test
    void measuresWithoutValuesHaveNoSelectorAndNoTab() {
        jdbc.execute("DELETE FROM SubGenre");
        jdbc.execute("UPDATE Artist SET subgenre_id = NULL");
        Detail d = page(Dimension.GENRE, "1");
        assertThat(d.selectors()).extracting(CatalogFilters.Selector::param).doesNotContain("subgenre");
        assertThat(d.mix()).extracting(CatalogDetailService.MixTab::id).startsWith("country").doesNotContain("subgenre");
    }

    @Test
    void oldPagesRedirectWithTheirFilters() {
        var controller = new CatalogDetailController(service);
        var params = new LinkedMultiValueMap<String, String>();
        params.add("gender", "2");
        params.add("genre", "2");   // the page's own catalog never was a filter
        params.add("listenYear", "2024");
        assertThat(controller.genre("1", params)).isEqualTo("redirect:/library?genre=1&gender=2&listenYear=2024");
        assertThat(controller.country("Puerto Rico", new LinkedMultiValueMap<>())).isEqualTo("redirect:/library?country=Puerto%20Rico");
        assertThatThrownBy(() -> controller.genre("99", params)).isInstanceOf(ResponseStatusException.class).hasMessageContaining("404");
        assertThatThrownBy(() -> controller.genre("abc", params)).isInstanceOf(ResponseStatusException.class);
        assertThatThrownBy(() -> controller.country("Atlantis", params)).isInstanceOf(ResponseStatusException.class);

        var model = new ExtendedModelMap();
        assertThat(controller.library(params, model)).isEqualTo("catalog/detail");
        assertThat(model.get("currentSection")).isEqualTo("library");
        controller.library(new LinkedMultiValueMap<>(Map.of("genre", List.of("1"))), model);
        assertThat(model.get("currentSection")).isEqualTo("genres");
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
        Detail d = page(Dimension.GENRE, "1");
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
        assertThat(r.hourNote()).isEqualTo("Peak hour 09:00 · 6 plays · 46.15%");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::share).containsExactly(69, 31);
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::count).containsExactly("9 plays", "4 plays");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::shareText).containsExactly("69.23", "30.77");
        assertThat(r.weekNote()).isEqualTo("Peak day Friday · 5 plays · 38.46%");
        assertThat(r.monthNote()).isEqualTo("Peak month March · 4 plays · 30.77%");
    }

    @Test
    void rhythmSplitsWeekdaysFromTheWeekendAndCounts13February2005() {
        var r = page(Dimension.GENRE, "1").rhythm();
        assertThat(r.hourBands()).extracting(CatalogDetailService.Band::share).containsExactly(0, 43, 29, 29);
        assertThat(r.hours().get(10).best()).isTrue();
        assertThat(r.hourNote()).isEqualTo("Peak hour 10:00 · 3 plays · 42.86%");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::name).containsExactly("Weekdays", "Weekend");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::share).containsExactly(43, 57);
        assertThat(r.week()).extracting(CatalogDetailService.Bar::label).containsExactly("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun");
        assertThat(r.week().get(0).best()).isTrue();
        assertThat(r.weekNote()).isEqualTo("Peak day Monday · 3 plays · 42.86%");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::count).containsExactly("3 plays", "4 plays");
        assertThat(r.weekBands()).extracting(CatalogDetailService.Band::shareText).containsExactly("42.86", "57.14");
        assertThat(r.monthBands()).extracting(CatalogDetailService.Band::name).containsExactly("Winter", "Spring", "Summer", "Fall", null);
        assertThat(r.monthBands().get(0).share()).isEqualTo(57);
        assertThat(r.monthNote()).isEqualTo("Peak month January · 3 plays · 42.86%");
    }

    @Test
    void subgenreAndCountryPages() {
        Detail sub = page(Dimension.SUBGENRE, "10");
        assertThat(sub.parentName()).isEqualTo("Reggaeton");
        assertThat(sub.parentHref()).isEqualTo("/library?genre=1");
        assertThat(sub.mix().get(0).label()).isEqualTo("Countries");
        Document subPage = DetailTemplateSupport.render("catalog/detail", ".cd-page", Map.of("d", sub));
        assertThat(subPage.select(".cd-eyebrow").text()).isEqualTo("Subgenre of Reggaeton");
        assertThat(subPage.select(".cd-eyebrow a").attr("href")).isEqualTo("/library?genre=1");

        Detail country = page(Dimension.COUNTRY, "Puerto Rico");
        assertThat(country.plays()).isEqualTo(8);
        assertThat(country.bars().get(0).href()).isEqualTo("/artists?country=Puerto%20Rico&countryMode=includes&view=table");
        assertThat(country.byPlays().get(0).href()).isEqualTo("/library?country=Puerto%20Rico");
    }

    @Test
    void pageRendersEverySection() throws Exception {
        Detail d = page(Dimension.GENRE, "1");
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
        assertThat(doc.select(".cd-mix [data-cd-mix-tab]").eachText()).containsExactly("Subgenres", "Countries", "Ethnicities", "Languages", "Listen years", "Release years");
        // Show buttons start on Plays; each column and bar is tagged with its measure
        assertThat(doc.select(".cd-mix").attr("data-show")).isEqualTo("plays");
        assertThat(doc.select(".cd-mix [data-cd-mix-show].is-on").attr("data-cd-mix-show")).isEqualTo("plays");
        assertThat(doc.select(".cd-mix [data-cd-mix-show]").eachAttr("data-cd-mix-show"))
                .containsExactly("all", "shares", "shares-male", "artists", "albums", "songs", "plays", "time");
        // All Shares keeps the five share columns, Shares + Male % each share with its male share
        assertThat(doc.select("[data-cd-mix-panel=subgenre] thead th[data-c=share]").eachText())
                .containsExactly("Artists share", "Albums share", "Songs share", "Plays share", "Time share");
        assertThat(doc.select("[data-cd-mix-panel=subgenre] thead th[data-c=male]").eachText())
                .containsExactly("Male artists %", "Male albums %", "Male songs %", "Male plays %", "Male time %");
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tbody tr").first().select("td[data-c]").eachAttr("data-c"))
                .containsExactly("share", "male", "share", "male", "share", "male", "share", "male", "share", "male");
        assertThat(doc.select(".cd-legend")).describedAs("Blue and pink need no legend").isEmpty();
        assertThat(doc.select("[data-cd-mix-panel=subgenre] thead th[data-m=artists]").eachText())
                .containsExactly("Artists", "Artists share", "Male artists", "Male artists %");
        assertThat(doc.select("[data-cd-mix-panel=subgenre] thead th[data-m]")).hasSize(20);
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tbody tr").first().select(".cd-bbar").eachAttr("data-m"))
                .containsExactly("artists", "albums", "songs", "plays", "time");
        // The hero boxes carry the same names, so the measure shown lights its box up
        assertThat(doc.select(".cd-hero .cd-bar").eachAttr("data-bar")).contains("artists", "albums", "songs", "plays", "time");
        assertThat(doc.select(".cd-mix .table-scroll > table.sticky-head")).hasSize(6);
        assertThat(doc.select("[data-cd-mix-panel=subgenre]").hasAttr("hidden")).isFalse();
        assertThat(doc.select("[data-cd-mix-panel=language]").hasAttr("hidden")).isTrue();
        assertThat(doc.select("[data-cd-mix-panel=subgenre] thead th").first().text()).isEqualTo("Subgenre");
        assertThat(doc.select("[data-cd-mix-panel=subgenre] thead th[data-m=plays] .is-active")).hasSize(1);
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tbody tr")).hasSize(3);
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tbody tr").first().select("td")).hasSize(21);
        assertThat(doc.select(".cd-mix tbody .cd-bbar .is-m")).isNotEmpty();
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tr.is-unset").text()).contains("Not set");
        // Name to the subgenre page, songs count to its Songs table; the unset row's name is plain text
        assertThat(doc.select("[data-cd-mix-panel=subgenre] tbody tr").first().selectFirst("td.cd-mn > a").attr("href")).isEqualTo("/library?genre=1&subgenre=10");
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
        // Number ones: a row per year, newest first, with a portrait for the artist
        assertThat(doc.select(".cd-ones tbody th").eachText()).containsExactly("2024", "2023", "2005");
        assertThat(doc.select(".cd-ones thead small").eachText()).containsExactly("2 of 3 male", "2 of 3 male", "2 of 3 male");
        assertThat(doc.select(".cd-ones .table-scroll > table.sticky-head tbody tr").first().select("a.cd-one").eachAttr("href"))
                .containsExactly("/artists/2", "/albums/20", "/songs/200");
        assertThat(doc.select(".cd-ones .cd-one .tf-im.is-artist")).hasSize(3);
        assertThat(doc.select(".cd-ones .is-run, .cd-ones .is-late, [data-cd-ones-btn]")).isEmpty();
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
        Detail d = page(Dimension.GENRE, "1");
        // Hero: every artist whose own genre is Reggaeton, every album whose album cascade is, as /artists?genre=1 lists them
        assertThat(d.bars().get(0).value()).isEqualTo(String.valueOf(jdbc.queryForObject(
                "SELECT COUNT(*) FROM Artist WHERE genre_id = 1", Integer.class)));
        assertThat(d.bars().get(1).value()).isEqualTo(String.valueOf(jdbc.queryForObject(
                "SELECT COUNT(*) FROM Album al JOIN Artist ar ON ar.id = al.artist_id WHERE COALESCE(al.override_genre_id, ar.genre_id) = 1",
                Integer.class)));
        // Each subgenre row: the artists and albums its links list (genre 1 and that subgenre, at their own level)
        for (MixRow row : d.mix().get(0).rows()) {
            String sub = row.unset() ? "IS NULL" : "= " + row.href().substring(row.href().lastIndexOf('=') + 1);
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
