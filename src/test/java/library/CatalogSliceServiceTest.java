package library;

import library.dto.CountryCardDTO;
import library.dto.GenreCardDTO;
import library.dto.LanguageCardDTO;
import library.repository.GenreRepository;
import library.repository.LanguageRepository;
import library.repository.LookupRepository;
import library.service.CatalogDetailService.Dimension;
import library.service.CatalogFilters;
import library.service.CatalogSliceService;
import library.service.CatalogWinningPeriodService;
import library.service.CountryService;
import library.service.GenreService;
import library.service.LanguageService;
import org.junit.jupiter.api.Test;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/** Filtered secondary catalog lists (Genres, Languages, Countries...): stats, number ones and winners inside the slice. */
class CatalogSliceServiceTest {

    private static CatalogFilters filters(Dimension page, Map<String, List<String>> params) {
        return CatalogFilters.from(page, params);
    }

    @Test
    void genderSliceRecomputesEveryCardStatAndTheNumberOnes() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            var winning = new CatalogWinningPeriodService(db.jdbcTemplate);
            var service = new LanguageService(mock(LanguageRepository.class), new LookupRepository(db.jdbcTemplate), db.jdbcTemplate, winning);

            // Female (id 2) songs: Selena's three plus Bad Bunny's "Ojitos Lindos" (song-level gender override)
            List<LanguageCardDTO> rows = service.getLanguages(null, "plays", "desc", null,
                    filters(Dimension.LANGUAGE, Map.of("gender", List.of("2"))));

            assertThat(rows).extracting(LanguageCardDTO::getName).containsExactly("Spanish", "English");
            LanguageCardDTO spanish = rows.get(0);
            assertThat(spanish.getSongCount()).isEqualTo(3);
            assertThat(spanish.getPlayCount()).isEqualTo(5);
            assertThat(spanish.getVatitoPlayCount()).isEqualTo(3);
            assertThat(spanish.getRobertloverPlayCount()).isEqualTo(2);
            // 210 s x 3 plays + 258 s x 1 (never played counts once) + 180 s x 2 plays
            assertThat(spanish.getTimeListened()).isEqualTo(1248L);
            assertThat(spanish.getFemaleCount()).isEqualTo(3);
            assertThat(spanish.getMaleCount()).isZero();
            assertThat(spanish.getFemalePlayCount()).isEqualTo(5);
            // Artists and albums from the slice's songs, split by the artist's own gender
            assertThat(spanish.getArtistCount()).isEqualTo(2);
            assertThat(spanish.getMaleArtistCount()).isEqualTo(1);
            assertThat(spanish.getFemaleArtistCount()).isEqualTo(1);
            assertThat(spanish.getAlbumCount()).isEqualTo(2);
            assertThat(spanish.getTopArtistName()).isEqualTo("Selena");
            assertThat(spanish.getTopSongName()).isEqualTo("Bidi Bidi Bom Bom");
            assertThat(spanish.getTopAlbumName()).isEqualTo("Amor Prohibido");

            LanguageCardDTO english = rows.get(1);
            assertThat(english.getSongCount()).isEqualTo(1);
            assertThat(english.getPlayCount()).isEqualTo(1);
            assertThat(english.getTopSongName()).isEqualTo("No Me Queda Mas");
        }
    }

    @Test
    void winningPeriodsCountOnlyThePlaysInTheSlice() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            var winning = new CatalogWinningPeriodService(db.jdbcTemplate);
            var service = new LanguageService(mock(LanguageRepository.class), new LookupRepository(db.jdbcTemplate), db.jdbcTemplate, winning);

            LanguageCardDTO allEnglish = service.getLanguages(null, "name", "asc", null).stream()
                    .filter(l -> l.getName().equals("English")).findFirst().orElseThrow();
            LanguageCardDTO femaleEnglish = service.getLanguages(null, "winningdays", "desc", null,
                            filters(Dimension.LANGUAGE, Map.of("gender", List.of("2")))).stream()
                    .filter(l -> l.getName().equals("English")).findFirst().orElseThrow();

            // Unfiltered English wins 05/01 (No Me Queda Mas) and 01/05 (Old Hit, a male song): female only keeps the first
            assertThat(allEnglish.getWinningDaysCount()).isEqualTo(2);
            assertThat(femaleEnglish.getWinningDaysCount()).isEqualTo(1);
        }
    }

    @Test
    void listenAndReleaseYearsDropTheCardsWithNothingInTheSlice() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            db.jdbcTemplate.update("INSERT INTO Play (id, artist, album, song, play_date, song_id, account)"
                    + " VALUES (13, 'The Static Hearts', 'Silent Record', 'Quiet Track', '2023-06-01 10:00:00', 6, 'vatito')");
            var winning = new CatalogWinningPeriodService(db.jdbcTemplate);
            var service = new GenreService(mock(GenreRepository.class), new LookupRepository(db.jdbcTemplate), db.jdbcTemplate, winning);

            List<GenreCardDTO> listened2023 = service.getGenres(null, "name", "asc", null,
                    filters(Dimension.GENRE, Map.of("listenYear", List.of("2023"))));
            assertThat(listened2023).extracting(GenreCardDTO::getName).containsExactly("Rock");
            assertThat(listened2023.get(0).getPlayCount()).isEqualTo(1);
            // Listen years keep only the songs played in them
            assertThat(listened2023.get(0).getSongCount()).isEqualTo(1);
            assertThat(listened2023.get(0).getWinningYearsCount()).isEqualTo(1);

            // Released 2022: Un Verano Sin Ti's two songs, by the album's date
            List<GenreCardDTO> released2022 = service.getGenres(null, "name", "asc", null,
                    filters(Dimension.GENRE, Map.of("releaseYear", List.of("2022"))));
            assertThat(released2022).extracting(GenreCardDTO::getName).containsExactly("Pop");
            assertThat(released2022.get(0).getSongCount()).isEqualTo(2);
            assertThat(released2022.get(0).getPlayCount()).isEqualTo(5);
        }
    }

    @Test
    void countriesAreKeyedByNameAndSortByTheSlicesNumbers() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            var service = new CountryService(db.jdbcTemplate, new CatalogWinningPeriodService(db.jdbcTemplate));

            // Spanish (language 1): Selena (Mexico) 5 plays, Bad Bunny (Puerto Rico) 5 plays, Guest Singer (Colombia) none
            List<CountryCardDTO> rows = service.getCountries(null, "time", "desc", null,
                    filters(Dimension.COUNTRY, Map.of("language", List.of("1"))));
            assertThat(rows).extracting(CountryCardDTO::getName).containsExactly("Puerto Rico", "Mexico");
            assertThat(rows).extracting(CountryCardDTO::getSongCount).containsExactly(2, 2);
            assertThat(rows).extracting(CountryCardDTO::getPlayCount).containsExactly(5, 5);
        }
    }

    @Test
    void sliceViewKeepsSearchAndSortOnItsLinks() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            var slices = new CatalogSliceService(db.jdbcTemplate, new CatalogWinningPeriodService(db.jdbcTemplate));
            MultiValueMap<String, String> params = new LinkedMultiValueMap<>();
            params.add("q", "Sp");
            params.add("sortby", "plays");
            params.add("gender", "2");
            params.add("genre", "1");
            params.add("language", "1");

            CatalogSliceService.SliceView view = slices.view(Dimension.LANGUAGE, "/languages", params);

            assertThat(view.filtered()).isTrue();
            // The page's own catalog (language) is not a filter on its own list
            assertThat(view.filters().values()).doesNotContainKey(Dimension.LANGUAGE);
            assertThat(view.clearHref()).isEqualTo("/languages?q=Sp&sortby=plays");
            assertThat(view.chips()).extracting(CatalogFilters.FilterChip::label).containsExactly("Pop", "Female");
            assertThat(view.chips()).extracting(CatalogFilters.FilterChip::removeHref)
                    .containsExactly("/languages?q=Sp&sortby=plays&gender=2", "/languages?q=Sp&sortby=plays&genre=1");
            assertThat(view.groups()).extracting(CatalogFilters.FilterGroup::label).doesNotContain("Language");
            assertThat(view.detail("/languages/1")).isEqualTo("/languages/1?genre=1&gender=2");
            assertThat(view.listSuffix()).isEqualTo("&genre=1&genreMode=includes&gender=2&genderMode=includes");
            assertThat(view.filters().pageParams()).extracting(CatalogFilters.Param::name).containsExactly("genre", "gender");
            assertThat(view.summary()).isEqualTo("Pop · Female");

            assertThat(slices.view(Dimension.LANGUAGE, "/languages", new LinkedMultiValueMap<>()).filtered()).isFalse();
        }
    }
}
