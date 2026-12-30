package library;

import library.dto.GenderCardDTO;
import library.dto.LanguageCardDTO;
import library.repository.LanguageRepository;
import library.service.CatalogWinningPeriodService;
import library.service.CatalogWinningPeriodService.CatalogAttribute;
import library.service.LanguageService;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

class CatalogWinningPeriodServiceTest {

    @Test
    void periodsAreCutAtTheirOwnEdgesAndTiesGoToTheLowestId() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            db.jdbcTemplate.update("DELETE FROM Play");
            // A male Saturday, a female Sunday that starts 2023 in that same week, a female spring day, and two dates that are none
            db.jdbcTemplate.update("""
                    INSERT INTO Play (id, artist, song, play_date, song_id, account) VALUES
                        (1, 'Bad Bunny', 'Titi Me Pregunto', '2022-12-31 10:00:00', 3, 'vatito'),
                        (2, 'Selena', 'Bidi Bidi Bom Bom', '2023-01-01 10:00:00', 1, 'vatito'),
                        (3, 'Selena', 'Bidi Bidi Bom Bom', '2023-03-01 10:00:00', 1, 'vatito'),
                        (4, 'Selena', 'Bidi Bidi Bom Bom', 'unknown', 1, 'vatito'),
                        (5, 'Selena', 'Bidi Bidi Bom Bom', '2023-02-30 10:00:00', 1, 'vatito')
                    """);
            GenderCardDTO male = gender(1), female = gender(2);

            new CatalogWinningPeriodService(db.jdbcTemplate)
                    .populateWinningCounts(List.of(male, female), GenderCardDTO::getId, CatalogAttribute.GENDER);

            // The week across New Year and Winter 2023 (December to February) are 1-1 ties
            assertThat(wins(male)).containsExactly(1, 1, 1, 1, 1, 0);
            assertThat(wins(female)).containsExactly(2, 1, 2, 1, 1, 1);
        }
    }

    @Test
    void topArtistOfALanguageCountsSongsInAnotherLanguageThanTheirArtist() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            // No Me Queda Mas is marked English while Selena is Spanish; it is the only English song with plays
            db.jdbcTemplate.update("DELETE FROM Play WHERE song_id = 8");
            LanguageService languages = new LanguageService(mock(LanguageRepository.class), db.jdbcTemplate,
                    new CatalogWinningPeriodService(db.jdbcTemplate));

            List<LanguageCardDTO> cards = languages.getLanguages(null, "plays", "desc");

            assertThat(cards).extracting(LanguageCardDTO::getName).containsExactly("Spanish", "English");
            // Without that song Selena ties Bad Bunny at 5 Spanish plays and wins on the lower id
            assertThat(cards).extracting(LanguageCardDTO::getTopArtistName).containsExactly("Selena", "Selena");
            assertThat(cards.getLast().getTopSongName()).isEqualTo("No Me Queda Mas");
            assertThat(cards.getLast().getTopAlbumName()).isEqualTo("Amor Prohibido");
        }
    }

    private static GenderCardDTO gender(int id) {
        GenderCardDTO card = new GenderCardDTO();
        card.setId(id);
        return card;
    }

    private static List<Integer> wins(GenderCardDTO card) {
        return List.of(card.getWinningDaysCount(), card.getWinningWeeksCount(), card.getWinningMonthsCount(),
                card.getWinningSeasonsCount(), card.getWinningYearsCount(), card.getWinningDecadesCount());
    }
}
