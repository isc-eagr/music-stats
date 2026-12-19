package library;

import library.dto.GenderCardDTO;
import library.dto.TimeframeCardDTO;
import library.dto.YearCardDTO;
import library.repository.LookupRepository;
import library.repository.SongRepositoryImpl;
import library.service.AppConfigService;
import library.service.CatalogWinningPeriodService;
import library.service.GenderService;
import library.service.TimeframeService;
import library.service.YearService;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * With "Combine linked songs" on, the Songs list shows linked versions as one card, so every song count
 * (catalogs, years, timeframes, Home) counts a linked group once; with it off each version counts.
 * The seed's Bidi Bidi Bom Bom (1) and Standalone Jam (5) are both Selena's, female, played in 2024.
 */
class LinkedSongCountTest {

    @Test
    void linkedVersionsCountAsOneSongOnlyWhenTheSettingIsOn() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            db.jdbcTemplate.update("INSERT INTO song_link_group (id, created_at, updated_at) VALUES (1, 'x', 'x')");
            db.jdbcTemplate.update("INSERT INTO song_link_group_member (group_id, song_id, created_at) VALUES (1, 1, 'x'), (1, 5, 'x')");

            assertCounts(db, false, 8, 4, 5, 3);
            assertCounts(db, true, 7, 3, 4, 2);
        }
    }

    private static void assertCounts(TestDatabaseSupport db, boolean combine, long librarySongs, int femaleSongs,
                                     int songs2024, int femaleSongs2024) {
        AppConfigService config = mock(AppConfigService.class);
        when(config.isCombineLinkedSongsEnabled()).thenReturn(combine);

        // Home
        SongRepositoryImpl home = new SongRepositoryImpl(db.jdbcTemplate);
        assertThat(home.getTotalSongsCount(combine)).isEqualTo(librarySongs);
        assertThat(home.getSongCountsByGender(combine).get("female")).isEqualTo((long) femaleSongs);

        // Genders catalog
        GenderService genders = new GenderService(new LookupRepository(db.jdbcTemplate), db.jdbcTemplate,
                new CatalogWinningPeriodService(db.jdbcTemplate));
        genders.setAppConfigService(config);
        GenderCardDTO female = genders.getGenders(null, "plays", "desc").stream()
                .filter(g -> g.getName().equals("Female")).findFirst().orElseThrow();
        assertThat(female.getSongCount()).isEqualTo(femaleSongs);

        // Listen Years catalog
        YearService years = new YearService(db.jdbcTemplate);
        years.setAppConfigService(config);
        YearCardDTO year = years.getListenYears("plays", "desc").stream()
                .filter(y -> y.getYear() == 2024).findFirst().orElseThrow();
        assertThat(year.getSongCount()).isEqualTo(songs2024);
        assertThat(year.getFemaleCount()).isEqualTo(femaleSongs2024);

        // Years timeframe list
        TimeframeService timeframes = new TimeframeService(db.jdbcTemplate);
        timeframes.setAppConfigService(config);
        TimeframeCardDTO card = timeframes.getTimeframeCardsWithCount(
                "years",
                null, null, null, null, null, null, null, null, null, null,
                null, null, null, null, null, null,
                null, null,
                null, null,
                null, null, null, null, null, null, null, null, null, null,
                null, null,
                null, null,
                "plays", "desc", 0, 10).getTimeframes().get(0);
        assertThat(card.getSongCount()).isEqualTo(songs2024);
        // The timeframe list reads gender ids (2 = male in the live DB); the seed's id 2 is Female, so Selena lands there
        assertThat(card.getMaleCount()).isEqualTo(femaleSongs2024);
    }
}
