package library;

import library.dto.ChartEntryDTO;
import library.dto.ChartHistoryDTO;
import library.dto.SongCardDTO;
import library.dto.SongStatsQuery;
import library.repository.ChartEntryRepository;
import library.repository.ChartRepository;
import library.repository.LookupRepository;
import library.repository.SongImageRepository;
import library.service.AppConfigService;
import library.service.ChartService;
import library.service.ConsistencyRankService;
import library.service.DetailPlaysService;
import library.service.ItunesService;
import library.service.RankNeighborsService;
import library.service.SongLinkService;
import library.service.SongService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static library.TestDatabaseSupport.songQueryWith;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Versions of a song linked together. Seed plays: Bidi Bidi (1) 3, No Me Queda Mas (2) 1, Titi (3) 5,
 * Ojitos (4) 0, Standalone Jam (5) 2, Quiet Track (6) 0, Unknown Silence (7) 0, Old Hit (8) 1.
 */
class LinkedSongVersionsTest {

    private TestDatabaseSupport db;
    private AppConfigService config;
    private SongLinkService links;
    private SongService songs;
    private ChartService charts;

    @BeforeEach
    void setUp() {
        db = TestDatabaseSupport.create();
        config = mock(AppConfigService.class);
        when(config.isCombineLinkedSongsEnabled()).thenReturn(true);
        ItunesService itunes = mock(ItunesService.class);
        when(itunes.getSongPresenceById(anyList())).thenReturn(Map.of());
        links = new SongLinkService(db.jdbcTemplate);
        songs = new SongService(db.songRepository, mock(SongImageRepository.class), new LookupRepository(db.jdbcTemplate),
                db.jdbcTemplate, itunes, config, links);
        charts = new ChartService(mock(ChartRepository.class), mock(ChartEntryRepository.class), db.jdbcTemplate, itunes, config, links);
    }

    @AfterEach
    void tearDown() {
        db.close();
    }

    // ---- Linking

    @Test
    void linkingToASongThatHasVersionsKeepsThemAll() {
        links.saveLinkedSongs(1, List.of(2));

        // From song 3's page, only song 1 is picked: song 2 comes along
        assertThat(links.saveLinkedSongs(3, List.of(1))).containsExactlyInAnyOrder(1, 2, 3);
        assertThat(links.getLinkedSongIds(2)).containsExactly(1, 2, 3);

        // Two groups become one, and no empty group stays behind
        links.saveLinkedSongs(4, List.of(5));
        links.saveLinkedSongs(4, List.of(5, 1));
        assertThat(links.getLinkedSongIds(3)).containsExactly(1, 2, 3, 4, 5);
        assertThat(db.jdbcTemplate.queryForObject("SELECT COUNT(*) FROM song_link_group", Integer.class)).isEqualTo(1);
    }

    @Test
    void oneVersionLeavesWithoutBreakingUpTheRest() {
        links.saveLinkedSongs(1, List.of(2, 3, 4));

        // Taken off the list on another version's page
        links.saveLinkedSongs(1, List.of(2, 3));
        assertThat(links.getLinkedSongIds(1)).containsExactly(1, 2, 3);
        assertThat(links.getLinkedSongIds(4)).containsExactly(4);

        // Clearing the list on its own page takes only that song out
        links.saveLinkedSongs(3, null);
        assertThat(links.getLinkedSongIds(3)).containsExactly(3);
        assertThat(links.getLinkedSongIds(1)).containsExactly(1, 2);

        // Moving to another song leaves the old versions together
        links.saveLinkedSongs(3, List.of(4));
        links.saveLinkedSongs(1, List.of(2, 5));
        links.saveLinkedSongs(5, List.of(4));
        assertThat(links.getLinkedSongIds(1)).containsExactly(1, 2);
        assertThat(links.getLinkedSongIds(5)).containsExactly(3, 4, 5);

        links.saveLinkedSongs(1, List.of());
        assertThat(links.getLinkedSongIds(2)).containsExactly(2);
    }

    @Test
    void aVersionWithoutPlaysCanBeDeletedAndTakesItsLinkAlong() {
        links.saveLinkedSongs(1, List.of(4, 2));
        assertThatThrownBy(() -> songs.deleteSong(2)).isInstanceOf(IllegalStateException.class);
        assertThat(songs.getOwnPlayCount(4)).isZero();
        assertThat(songs.getPlayCountForSong(4)).isEqualTo(4);

        songs.deleteSong(4);
        charts.forgetDeletedLinkedSongs();

        assertThat(links.getLinkedSongIds(1)).containsExactly(1, 2);
        assertThat(db.jdbcTemplate.queryForList("SELECT period_key FROM chart_regeneration_pending", String.class))
                .contains("2024-W01", "2024-W05");
    }

    @Test
    void chartsAndListsPickTheSameMainVersion() {
        // "Alive" is a plain title, not a live version
        db.jdbcTemplate.update("UPDATE Song SET name = 'Alive' WHERE id = 1");
        db.jdbcTemplate.update("UPDATE Song SET name = 'Alive Remix' WHERE id = 2");
        links.saveLinkedSongs(1, List.of(2));

        assertThat(links.mainVersions().entryBySong()).isEqualTo(Map.of(1, 1, 2, 1));
        assertThat(links.getLinkedSongs(2).getFirst().getId()).isEqualTo(1);
        assertThat(charts.rankWeeklySongs("2024-W01")).extracting(ChartEntryDTO::getSongId, ChartEntryDTO::getPlayCount)
                .containsExactly(org.assertj.core.groups.Tuple.tuple(1, 3), org.assertj.core.groups.Tuple.tuple(3, 2));
        assertThat(ids(Map.of("sortBy", "plays", "sortDirection", "desc", "limit", 2))).containsExactly(3, 1);

        // Renaming the main one hands the entry over, so its weeks are ranked again
        db.jdbcTemplate.update("DELETE FROM chart_regeneration_pending");
        db.jdbcTemplate.update("UPDATE Song SET name = 'Alive (Extended Live Remix)' WHERE id = 1");
        charts.queueWeeklySongChartsIfMainVersionChanged(2, 1);
        assertThat(links.chooseMainSongId(List.of(1, 2))).isEqualTo(2);
        assertThat(db.jdbcTemplate.queryForList("SELECT period_key FROM chart_regeneration_pending", String.class)).contains("2024-W01");
    }

    // ---- Songs list

    @Test
    void pagesNeverRepeatOrSkipASong() {
        links.saveLinkedSongs(1, List.of(5));
        for (String sort : List.of("name", "plays", "time", "artist", "album", "genre", "first_listened", "days_listened", "weekly_chart_peak", "random")) {
            List<Integer> paged = new ArrayList<>();
            for (int page = 0; page < 4; page++) {
                paged.addAll(ids(Map.of("sortBy", sort, "sortDirection", "desc", "randomSeed", 7, "limit", 2, "offset", page * 2)));
            }
            assertThat(paged).as(sort).hasSize(7).doesNotHaveDuplicates()
                    .isEqualTo(ids(Map.of("sortBy", sort, "sortDirection", "desc", "randomSeed", 7, "limit", 50)));
        }
        assertThat(ids(Map.of("sortBy", "random", "randomSeed", 7, "limit", 50)))
                .isNotEqualTo(ids(Map.of("sortBy", "name", "limit", 50)))
                .isNotEqualTo(ids(Map.of("sortBy", "random", "randomSeed", 8, "limit", 50)));
    }

    @Test
    void theCardAddsUpEveryVersion() {
        // The weekly peak and the yearly placement belong to Bidi Bidi, which No Me Queda Mas now stands for
        links.saveLinkedSongs(1, List.of(2));
        SongCardDTO card = card(2);
        assertThat(card.getPlayCount()).isEqualTo(4);
        assertThat(card.getTimeListened()).isEqualTo(3 * 210 + 200L);
        assertThat(card.getDaysListened()).isEqualTo(4);
        assertThat(card.getMonthsListened()).isEqualTo(2);
        assertThat(card.getFirstListenedDate()).isEqualTo("01-Jan-2024");
        assertThat(card.getLastListenedDate()).isEqualTo("01-Feb-2024");
        assertThat(card.getWeeklyChartPeak()).isEqualTo(1);
        assertThat(card.getWeeklyChartWeeks()).isEqualTo(2);
        assertThat(card.getYearlyChartPeak()).isEqualTo(2);
        assertThat(card.getTrlDays()).isEqualTo(2);
        assertThat(card.getLinkedSongCount()).isEqualTo(2);
        assertThat(card.getTotalPlayBreakdownItems())
                .containsExactly("Bidi Bidi Bom Bom (Amor Prohibido): 3", "No Me Queda Mas (Amor Prohibido): 1");

        // Without the setting every version is back on its own
        when(config.isCombineLinkedSongsEnabled()).thenReturn(false);
        assertThat(card(2).getPlayCount()).isEqualTo(1);
        assertThat(card(2).getWeeklyChartPeak()).isNull();
        assertThat(card(1).getPlayCount()).isEqualTo(3);
    }

    @Test
    void playsDatesAndChartsFilterByTheWholeGroupAndTheRestByVersion() {
        links.saveLinkedSongs(1, List.of(2));

        assertFiltered(Map.of("playCountMin", 4), 2, 3);
        assertFiltered(Map.of("playCountMin", 1, "playCountMax", 3), 5, 8);
        assertFiltered(Map.of("lastListenedDate", "2024-02-01", "lastListenedDateMode", "exact"), 2);
        assertFiltered(Map.of("firstListenedDate", "2024-01-05", "firstListenedDateMode", "exact"));
        assertFiltered(Map.of("weeklyChartWeeks", 2), 2);
        assertFiltered(Map.of("trlDays", 2), 2);
        assertFiltered(Map.of("accounts", List.of("robertlover"), "accountMode", "includes"), 2, 3, 5);
        assertFiltered(Map.of("listenedDateFrom", "2024-02-01", "listenedDateTo", "2024-02-02"), 2);

        // Genre stays per version: Bidi Bidi is Rock, No Me Queda Mas is Dance, and the match shows the whole group's plays
        assertFiltered(Map.of("genreIds", List.of(2), "genreMode", "includes"), 1, 6, 8);
        assertFiltered(Map.of("genreIds", List.of(2), "genreMode", "includes", "playCountMin", 4), 1);
        assertFiltered(Map.of("genreIds", List.of(3), "genreMode", "includes", "weeklyChartWeeks", 2), 2);
        assertThat(songs.listSongs(query(Map.of("genreIds", List.of(2), "genreMode", "includes", "playCountMin", 4))))
                .extracting(SongCardDTO::getPlayCount).containsExactly(4);
    }

    // ---- Song page

    @Test
    void versionsRankAsOneSong() {
        links.saveLinkedSongs(1, List.of(5));
        for (int version : List.of(1, 5)) {
            Map<String, Integer> ranks = songs.getAllSongRankings(version);
            // 3 + 2 plays tie with Titi's 5: overall goes to the lower id of the main version
            assertThat(ranks).as("song " + version).containsEntry("artist", 1).containsEntry("gender", 1)
                    .containsEntry("overall", links.mainVersions().entryOf(version) < 3 ? 1 : 2);
        }
        assertThat(songs.getSongCount()).isEqualTo(7);
        // The songs behind move up one place: No Me Queda Mas was third among Selena's
        assertThat(songs.getAllSongRankings(2)).containsEntry("artist", 2);
        assertThat(songs.getSongRankInYear(1, 2024, 1)).isEqualTo(1);
        assertThat(songs.getSongRankInYear(5, 2023, 0)).isNull();
        // The group belongs to an album or a year when any version does
        assertThat(songs.getAllSongRankings(1)).containsEntry("album", 1);
        assertThat(songs.getAllSongRankings(5)).doesNotContainKey("album").containsEntry("releaseYear", 1);

        when(config.isCombineLinkedSongsEnabled()).thenReturn(false);
        assertThat(songs.getAllSongRankings(2)).containsEntry("artist", 3);
        assertThat(songs.getAllSongRankings(5)).containsEntry("overall", 3);
        assertThat(songs.getSongCount()).isEqualTo(8);
    }

    @Test
    void rankTooltipsLandOnTheBadgeForEveryVersion() {
        links.saveLinkedSongs(1, List.of(5));
        RankNeighborsService neighbors = new RankNeighborsService(db.jdbcTemplate);
        for (int song = 1; song <= 8; song++) {
            Map<String, Integer> ranks = songs.getAllSongRankings(song);
            for (String attribute : List.of("overall", "gender", "genre", "subgenre", "ethnicity", "language", "country", "artist", "album", "releaseYear")) {
                var items = neighbors.forSong(song, attribute, songs.songVersions()).items();
                Integer rank = items.stream().filter(RankNeighborsService.Neighbor::current)
                        .map(RankNeighborsService.Neighbor::rank).findFirst().orElse(null);
                assertThat(rank).as(song + " " + attribute).isEqualTo(ranks.get(attribute));
                assertThat(items.stream().filter(item -> Set.of(1, 5).contains(item.id()))).hasSizeLessThanOrEqualTo(1);
            }
        }
    }

    @Test
    void thePlaysTabCountsEveryVersion() {
        links.saveLinkedSongs(1, List.of(5));
        DetailPlaysService plays = new DetailPlaysService(db.jdbcTemplate);
        for (int version : List.of(1, 5)) {
            var ranks = plays.yearRanks(DetailPlaysService.Kind.SONG, version, songs.songVersions());
            var tab = plays.build(plays.songScope(version, songs.songVersions()), ranks);
            assertThat(tab.total()).isEqualTo(5).isEqualTo(songs.getPlayCountForSong(version));
            assertThat(tab.latest()).extracting(DetailPlaysService.LatestPlay::songId).containsExactly(5, 5, 1, 1, 1);
            assertThat(ranks.get(2024)[0]).isEqualTo(songs.getSongRankInYear(version, 2024, 0));
            assertThat(ranks.get(2024)[1]).isEqualTo(1);
            assertThat(plays.rankMoves(DetailPlaysService.Kind.SONG, version, songs.songVersions()).moves())
                    .noneMatch(move -> Set.of(1, 5).contains(move.otherId()));
            assertThat(new ConsistencyRankService(db.jdbcTemplate)
                    .findRanks(ConsistencyRankService.Catalog.SONGS, version, songs.songVersions()).orElseThrow()
                    .periods().get("months").rank()).isEqualTo(1);
        }
    }

    @Test
    void yearRanksOfEveryOtherSongCountTheVersionsOnce() {
        links.saveLinkedSongs(1, List.of(5));
        DetailPlaysService plays = new DetailPlaysService(db.jdbcTemplate);
        for (int song : List.of(1, 2, 3, 5, 8)) {
            plays.yearRanks(DetailPlaysService.Kind.SONG, song, songs.songVersions()).forEach((year, ranks) ->
                    assertThat(ranks[0]).as(song + " in " + year).isEqualTo(songs.getSongRankInYear(song, year, 0)));
        }
        // Bidi Bidi's 4 plays and its version's 2 pass Titi's 5; apart, Titi leads
        db.jdbcTemplate.update("INSERT INTO Play (id, artist, song, play_date, song_id, account) "
                + "VALUES (100, 'Selena', 'Bidi Bidi Bom Bom', '2024-06-01 10:00:00', 1, 'vatito')");
        assertThat(plays.yearRanks(DetailPlaysService.Kind.SONG, 1, songs.songVersions()).get(2024)[0]).isEqualTo(1);
        assertThat(plays.yearRanks(DetailPlaysService.Kind.SONG, 1).get(2024)[0]).isEqualTo(2);
    }

    // ---- Weekly chart history

    @Test
    void weeklyHistoryShowsOnEveryVersionsPages() {
        // Titi (Bad Bunny) and Bidi Bidi (Selena) are the same song now, charting only as one of them from here on
        links.saveLinkedSongs(1, List.of(3));
        db.jdbcTemplate.update("DELETE FROM ChartEntry WHERE id = 2");

        for (int artist : List.of(1, 2)) {
            assertThat(charts.combineLinkedSongChartHistory(charts.getArtistSongChartHistory(artist)))
                    .extracting(ChartHistoryDTO::getId, ChartHistoryDTO::getTotalWeeks, ChartHistoryDTO::getDebutWeek)
                    .containsExactly(org.assertj.core.groups.Tuple.tuple(artist == 1 ? 1 : 3, 2, "2024-W01"));
        }
        assertThat(chartedTracks(1)).containsExactly(1);
        assertThat(chartedTracks(2)).containsExactly(3);

        // Both artists on one page, or both versions on one album: a single row
        assertThat(charts.combineLinkedSongChartHistory(charts.getAggregatedArtistSongChartHistory(1, List.of(2)))).hasSize(1);
        links.saveLinkedSongs(1, List.of(3, 2));
        assertThat(chartedTracks(1)).hasSize(1);
        assertThat(charts.getFeaturedArtistSongChartHistory(4)).extracting(ChartHistoryDTO::getId, ChartHistoryDTO::isFeaturedOn)
                .containsExactly(org.assertj.core.groups.Tuple.tuple(2, true));

        when(config.isCombineLinkedSongsEnabled()).thenReturn(false);
        assertThat(charts.getSongChartHistory(3)).extracting(ChartHistoryDTO::getTotalWeeks).containsExactly(1);
        assertThat(charts.getChartHistoryForItem(1, "song", "seasonal")).isEmpty();
        assertThat(charts.getFeaturedArtistSongChartHistory(4)).isEmpty();
    }

    private List<Object> chartedTracks(int albumId) {
        return charts.getAlbumAllSongsWithWeeklyStats(albumId).stream()
                .filter(track -> Boolean.TRUE.equals(track.get("charted"))).map(track -> track.get("id")).toList();
    }

    private static SongStatsQuery query(Map<String, Object> overrides) {
        return songQueryWith(overrides);
    }

    private List<Integer> ids(Map<String, Object> overrides) {
        return songs.listSongs(query(overrides)).stream().map(SongCardDTO::getId).toList();
    }

    private SongCardDTO card(int songId) {
        return songs.listSongs(query(Map.of("includeExpensiveStats", true, "limit", 50))).stream()
                .filter(song -> song.getId() == songId).findFirst().orElseThrow();
    }

    /** The list, its total and its tiles always agree. */
    private void assertFiltered(Map<String, Object> filters, Integer... expected) {
        assertThat(ids(filters)).as(filters.toString()).containsExactlyInAnyOrder(expected);
        assertThat(songs.countSongs(query(filters))).as(filters.toString()).isEqualTo(expected.length);
        assertThat(songs.countSongBreakdowns(query(filters)).gender().values().stream().mapToLong(Number::longValue).sum())
                .as(filters.toString()).isEqualTo(expected.length);
    }
}
