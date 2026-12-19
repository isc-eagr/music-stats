package library;

import library.service.CatalogDetailService;
import library.service.CatalogDetailService.Detail;
import library.service.CatalogDetailService.HeroBar;
import library.service.CatalogDetailService.Dimension;
import library.service.CatalogFilters;
import library.service.TopLists;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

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
        assertThat(d.breakdownTitle()).isEqualTo("Subgenres");
        assertThat(d.breakdown()).extracting(CatalogDetailService.BreakdownRow::name).containsExactly("Trap Latino", "Perreo", "Not set");
        assertThat(d.breakdown().get(0).href())
                .isEqualTo("/songs?genre=1&genreMode=includes&subgenre=10&subgenreMode=includes&view=table");
        assertThat(d.breakdown().get(0).unset()).isFalse();
        assertThat(d.breakdown().get(2).href()).isEqualTo("/songs?genre=1&genreMode=includes&subgenreMode=isnull&view=table");
        assertThat(d.breakdown().get(2).unset()).isTrue();
        assertThat(d.mixes()).extracting(CatalogDetailService.MixCard::title).containsExactly("Languages", "Countries", "Ethnicities");
        assertThat(d.mixes().get(1).rows()).extracting(CatalogDetailService.BreakdownRow::name)
                .containsExactly("Puerto Rico", "Colombia", "United States");
        assertThat(d.mixes().get(1).rows().get(0).href())
                .isEqualTo("/songs?genre=1&genreMode=includes&country=Puerto%20Rico&countryMode=includes&view=table");
        assertThat(d.mixes().get(1).rows().get(0).share()).isEqualTo("57.14");
        assertThat(d.mixes().get(1).rows().get(0).plays()).isEqualTo("4");
        // Every card row carries plays, time, male plays and male time, each with its share
        assertThat(d.breakdown()).allSatisfy(r -> {
            assertThat(List.of(r.share(), r.timeShare(), r.male(), r.maleTimeShare())).allMatch(v -> v.matches("\\d+\\.\\d{2}"));
            assertThat(List.of(r.plays(), r.time(), r.maleCount(), r.maleTime())).doesNotContainNull();
        });

        Detail language = service.build(Dimension.LANGUAGE, "1").orElseThrow();
        assertThat(language.breakdownTitle()).isEqualTo("Genres");
        assertThat(language.mixes()).extracting(CatalogDetailService.MixCard::title).containsExactly("Countries", "Ethnicities", "Subgenres");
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
        assertThat(d.years()).allSatisfy(y -> assertThat(y.rank()).isNull());
        assertThat(d.years().get(d.years().size() - 1).playsTitle()).isEqualTo("2023: 3 plays");
        assertThat(d.firstPlay()).isEqualTo("13/02/2005");
        assertThat(d.lastPlay()).isEqualTo("02/01/2023");
        assertThat(d.rhythm().hourNote()).isEqualTo("Peak hour 10:00 · 3 plays · 100.00%");
        // Every link keeps the filters; a link that sets a catalog itself replaces that catalog's filter
        assertThat(d.bars().get(0).href())
                .isEqualTo("/artists?language=1&languageMode=includes&genre=1&genreMode=includes&gender=2&genderMode=includes&view=table");
        assertThat(d.bars().get(0).split().maleHref())
                .isEqualTo("/artists?language=1&languageMode=includes&genre=1&genreMode=includes&view=table&genderMode=includes&gender=2");
        assertThat(d.breakdownTitle()).isEqualTo("Genres");
        assertThat(d.breakdown().get(0).href())
                .isEqualTo("/songs?language=1&languageMode=includes&gender=2&genderMode=includes&genre=1&genreMode=includes&view=table");
        assertThat(d.mixes()).extracting(CatalogDetailService.MixCard::title).containsExactly("Countries", "Ethnicities", "Subgenres");

        Detail g = filtered(Dimension.GENRE, "1", Map.of("country", List.of("Colombia")));
        // A filtered catalog gets no mix card, and the genre page stops counting artists by their own genre
        assertThat(g.mixes()).extracting(CatalogDetailService.MixCard::title).containsExactly("Languages", "Ethnicities");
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
        assertThat(d.bars().subList(0, 3)).extracting(HeroBar::value).containsExactly("2", "2", "2");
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

    @Test
    void yearsCarryTheRankAmongPeersAndPeersAreRankedTwoWays() {
        Detail d = service.build(Dimension.GENRE, "1").orElseThrow();
        assertThat(d.years()).hasSize(20);
        assertThat(d.years().get(0).rank()).isEqualTo(1);
        assertThat(d.years().get(1).rank()).isNull();
        assertThat(d.years().get(18).year()).isEqualTo(2023);
        assertThat(d.years().get(18).rank()).isEqualTo(1);
        assertThat(d.years().get(19).rank()).isEqualTo(2);
        // Time has its own yearly rank and value, so the Time toggle changes the pills too
        assertThat(d.years().get(18).plays()).isEqualTo("3");
        assertThat(d.years().get(18).playsTitle()).endsWith("· 3 plays");
        assertThat(d.years().get(18).timeRank()).isNotNull();
        assertThat(d.years().get(18).timeTitle()).endsWith("listened");
        assertThat(d.years().get(1).timeRank()).isNull();
        assertThat(d.playsStream().male()).startsWith("M").endsWith("Z");
        assertThat(d.playsStream().note()).isEqualTo("Peak year 2023 with 3 plays");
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
        assertThat(sub.breakdownTitle()).isEqualTo("Countries");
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
        assertThat(doc.select(".cd-gender, .cd-gcol, .cd-tile")).isEmpty();
        assertThat(doc.select(".cd-bar a.cd-bar-hd").eachAttr("href")).containsExactly(
                "/artists?genre=1&genreMode=includes&view=table", "/albums?genre=1&genreMode=includes&view=table",
                "/songs?genre=1&genreMode=includes&view=table");
        assertThat(doc.select(".cd-bar-track")).hasSize(5);
        assertThat(doc.select(".cd-bar-pc a")).hasSize(6);
        Element playsBar = doc.select(".cd-bar").get(3);
        assertThat(playsBar.select(".cd-bar-v").text()).isEqualTo("7");
        assertThat(playsBar.select(".cd-bar-pc > *").eachText()).containsExactly("57.14%", "42.86%");
        assertThat(playsBar.select(".cd-bar-track .is-m").attr("style")).isEqualTo("flex: 57 1 0");
        assertThat(doc.select(".cd-break a.cd-mrow")).hasSize(3);
        // All four cards share one layout: Plays, Time, Male and Male time, each value with its share under it
        assertThat(doc.select(".cd-mix .cd-mhead")).allSatisfy(h ->
                assertThat(h.select("span:not(.cd-mname-h)").eachText()).containsExactly("Plays", "Time", "Male", "Male time"));
        assertThat(doc.select(".cd-mix a.cd-mrow").first().select(".cd-pc small")).hasSize(4);
        assertThat(doc.select(".cd-mix a.cd-mrow .cd-bbar .is-m")).isNotEmpty();
        // The breakdown leads the row of equal-width mix cards instead of stretching across the page on its own
        assertThat(doc.select(".cd-mixes > section").first().hasClass("cd-break")).isTrue();
        assertThat(doc.select(".cd-mixes > .cd-mix")).isNotEmpty();
        assertThat(doc.select(".cd-break a.cd-mrow.is-unset").text()).contains("Not set");
        assertThat(doc.select(".cd-break a.cd-mrow").first().attr("href"))
                .isEqualTo("/songs?genre=1&genreMode=includes&subgenre=10&subgenreMode=includes&view=table");
        assertThat(doc.select("[data-cd-stream]")).hasSize(2);
        assertThat(doc.select(".cd-pill")).hasSize(20);
        assertThat(doc.select(".cd-pill [data-cd-pill=plays] b.is-one")).hasSize(2);
        assertThat(doc.select(".cd-pill [data-cd-pill=time]")).hasSize(20).allMatch(e -> e.hasAttr("hidden"));
        assertThat(doc.select(".cd-pill [data-cd-pill=plays]")).noneMatch(e -> e.hasAttr("hidden"));
        assertThat(doc.select(".cd-peer.is-self")).hasSize(2);
        assertThat(doc.select(".dp-hours > i")).hasSize(24);
        assertThat(doc.select(".dp-wk .dp-sband")).hasSize(2);
        assertThat(doc.select(".dp-wk > div")).hasSize(7);
        assertThat(doc.select(".dp-moy:not(.dp-wk) > div")).hasSize(12);
        assertThat(doc.select(".cd-mix")).describedAs("the breakdown plus three mix cards").hasSize(4);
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
        // The breakdown leads the mix grid, then the top lists, the peers and the rhythm panels
        assertThat(doc.select(".cd-page > *").eachAttr("class")).containsSubsequence(
                "cd-mixes", "dt-card cd-card tf-top", "dt-card cd-card cd-peers", "dt-card cd-card cd-when");
        // No tabs: everything lives on one page
        assertThat(doc.select("[role=tablist], .detail-tabs")).isEmpty();
    }
}
