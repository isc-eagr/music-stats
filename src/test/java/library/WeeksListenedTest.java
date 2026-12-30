package library;

import library.dto.ConsistencyPeriodDTO;
import library.repository.ArtistImageRepository;
import library.repository.ArtistRepository;
import library.repository.LookupRepository;
import library.repository.SongRepository.VersionView;
import library.service.AlbumService;
import library.service.AppConfigService;
import library.service.ArtistService;
import library.service.ConsistencyRankService;
import library.service.ConsistencyRankService.Catalog;
import library.service.ItunesService;
import library.service.SongLinkService;
import library.service.SongService;
import library.util.SongVersions;
import library.util.WeekSql;
import org.junit.jupiter.api.Test;

import java.time.LocalDate;
import java.util.Set;

import static library.TestDatabaseSupport.albumQueryWith;
import static library.TestDatabaseSupport.artistQueryWith;
import static library.TestDatabaseSupport.mapOf;
import static library.TestDatabaseSupport.songQueryWith;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Weeks listened: whole Monday to Sunday weeks on every screen, also the one that crosses New Year. */
class WeeksListenedTest {

    @Test
    void weekNumberChangesOnlyWhenAMondayStarts() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            // Every day of 30 years, first and last minute, against the weekly charts' own week key
            assertThat(db.jdbcTemplate.queryForMap("""
                    WITH RECURSIVE days(d) AS (SELECT '2003-12-29' UNION ALL SELECT date(d, '+1 day') FROM days WHERE d < '2034-01-01'),
                    weeks AS (
                        SELECT strftime('%%Y-W%%W', date(d, 'weekday 0', '-6 days')) AS week_key, %s AS first_minute, %s AS last_minute FROM days
                    )
                    SELECT COUNT(DISTINCT week_key) AS weeks, COUNT(DISTINCT first_minute) AS numbers,
                           COUNT(DISTINCT week_key || first_minute) AS pairs, SUM(first_minute <> last_minute) AS split_days
                    FROM weeks""".formatted(WeekSql.number("d || ' 00:00'"), WeekSql.number("d || ' 23:59'"))))
                    .containsEntry("weeks", 1566).containsEntry("numbers", 1566)
                    .containsEntry("pairs", 1566).containsEntry("split_days", 0);
        }
    }

    @Test
    void theNewYearWeekCountsOnceOnEveryScreen() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            db.jdbcTemplate.update("DELETE FROM Play");
            // Titi Me Pregunto (3): both sides of New Year 2026, then the Monday after = 2 weeks
            addPlay(db, 3, "2025-12-29 00:00");
            addPlay(db, 3, "2026-01-01 10:00");
            addPlay(db, 3, "2026-01-04 23:59");
            addPlay(db, 3, "2026-01-05 00:00");
            // Bidi Bidi Bom Bom (1): one play in two ordinary weeks, started later
            addPlay(db, 1, "2026-02-02 10:00");
            addPlay(db, 1, "2026-02-09 10:00");

            for (VersionView versions : new VersionView[] {VersionView.SEPARATE, new VersionView(true, Set.of())}) {
                assertThat(db.songRepository.findSongsWithStats(songQueryWith(
                        mapOf("sortBy", "weeks_listened", "sortDirection", "desc", "includeExpensiveStats", true)), versions))
                        .filteredOn(row -> row.id() == 3).singleElement().satisfies(row -> assertThat(row.weeksListened()).isEqualTo(2));
            }
            assertThat(db.albumRepository.findAlbumsWithStats(albumQueryWith(mapOf("sortBy", "weeks_listened", "sortDir", "desc"))))
                    .filteredOn(row -> row.id() == 2).singleElement().satisfies(row -> assertThat(row.weeksListened()).isEqualTo(2));
            assertThat(db.artistRepository.findArtistsWithStats(artistQueryWith(mapOf("sortBy", "weeks_listened", "sortDir", "desc"))))
                    .filteredOn(row -> row.id() == 2).singleElement().satisfies(row -> assertThat(row.weeksListened()).isEqualTo(2));

            assertThat(new SongService(db.songRepository, null, null, db.jdbcTemplate, null, mock(AppConfigService.class), null)
                    .getUniqueWeeksPlayedForSong(3)).isEqualTo(2);
            assertThat(new AlbumService(db.albumRepository, null, null, db.jdbcTemplate, null)
                    .getUniqueWeeksPlayedForAlbum(2)).isEqualTo(2);
            ItunesService itunes = mock(ItunesService.class);
            when(itunes.getAllItunesSongIdsJson()).thenReturn("[]");
            assertThat(new ArtistService(mock(ArtistRepository.class), mock(ArtistImageRepository.class), mock(LookupRepository.class),
                    db.jdbcTemplate, itunes, mock(SongLinkService.class))
                    .getScopedMetricsForArtist(2, true, false, false).uniqueWeeks()).isEqualTo(2);

            // Both have 2 weeks, so the later start (higher share) ranks first even with fewer plays
            ConsistencyRankService ranks = new ConsistencyRankService(db.jdbcTemplate);
            assertThat(weeksRank(ranks, Catalog.SONGS, 1)).isEqualTo(1);
            assertThat(weeksRank(ranks, Catalog.SONGS, 3)).isEqualTo(2);
            assertThat(weeksRank(ranks, Catalog.ALBUMS, 2)).isEqualTo(2);
            assertThat(weeksRank(ranks, Catalog.ARTISTS, 2)).isEqualTo(2);
        }
    }

    @Test
    void weeksSinceTheFirstPlayAreCountedTheSameWay() {
        // Sunday to Monday is already a second week; the New Year week is one
        assertThat(totalWeeks("2026-01-04", "2026-01-05")).isEqualTo(2);
        assertThat(totalWeeks("2025-12-29", "2026-01-04")).isEqualTo(1);
        assertThat(totalWeeks("2026-01-04", "2026-01-04")).isEqualTo(1);
        // Ten years are 522 weeks, not 10 x 52
        assertThat(totalWeeks("2015-01-05", "2025-01-06")).isEqualTo(523);
    }

    private static long totalWeeks(String firstPlay, String today) {
        return ConsistencyPeriodDTO.of(1, 1, 1, 1, LocalDate.parse(firstPlay), LocalDate.parse(today)).get(1).total();
    }

    private static int weeksRank(ConsistencyRankService ranks, Catalog catalog, int id) {
        return ranks.findRanks(catalog, id, SongVersions.SEPARATE).orElseThrow().periods().get("weeks").rank();
    }

    private static void addPlay(TestDatabaseSupport db, int songId, String playDate) {
        db.jdbcTemplate.update("INSERT INTO Play (play_date, song_id, account) VALUES (?, ?, 'vatito')", playDate, songId);
    }
}
