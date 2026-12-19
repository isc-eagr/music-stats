package library;

import library.dto.CatalogCardStats;
import library.dto.YearCardDTO;
import library.repository.EthnicityRepository;
import library.repository.GenreRepository;
import library.repository.LanguageRepository;
import library.repository.LookupRepository;
import library.repository.SubGenreRepository;
import library.service.CatalogWinningPeriodService;
import library.service.CountryService;
import library.service.EthnicityService;
import library.service.GenreService;
import library.service.LanguageService;
import library.service.SubGenreService;
import library.service.YearService;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/** The Male count columns of the catalog tables sort every catalog by the raw male numbers. */
class CatalogMaleCountSortRegressionTest {

    private static final Map<String, Function<CatalogCardStats, Number>> CATALOG_KEYS = Map.of(
            "maleartists", CatalogCardStats::getMaleArtistCount,
            "malealbums", CatalogCardStats::getMaleAlbumCount,
            "malesongs", CatalogCardStats::getMaleCount,
            "maleplays", CatalogCardStats::getMalePlayCount,
            "maletime", CatalogCardStats::getMaleTimeListened);

    private static final Map<String, Function<YearCardDTO, Number>> YEAR_KEYS = Map.of(
            "maleartists", YearCardDTO::getMaleArtistCount,
            "malealbums", YearCardDTO::getMaleAlbumCount,
            "malesongs", YearCardDTO::getMaleCount,
            "maleplays", YearCardDTO::getMalePlayCount,
            "maletime", YearCardDTO::getMaleTimeListened);

    /**
     * Artist and album counts follow the artist (own value and own gender), as the Artists and Albums lists filter
     * them, so a table count opens a list of the same size. Bad Bunny's female-override song (Ojitos Lindos) still
     * counts as a female song, but leaves him and his album male.
     */
    @Test
    void artistAndAlbumCountsFollowTheArtistLikeTheLists() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            LookupRepository lookups = new LookupRepository(db.jdbcTemplate);
            CatalogWinningPeriodService winning = new CatalogWinningPeriodService(db.jdbcTemplate);
            CountryService countries = new CountryService(db.jdbcTemplate, winning);
            EthnicityService ethnicities = new EthnicityService(mock(EthnicityRepository.class), lookups, db.jdbcTemplate, winning);
            LanguageService languages = new LanguageService(mock(LanguageRepository.class), lookups, db.jdbcTemplate, winning);

            var puertoRico = countries.getCountries(null, "plays", "desc").stream()
                    .filter(c -> "Puerto Rico".equals(c.getName())).findFirst().orElseThrow();
            assertThat(List.of(puertoRico.getArtistCount(), puertoRico.getMaleArtistCount(), puertoRico.getFemaleArtistCount()))
                    .containsExactly(1, 1, 0);
            assertThat(List.of(puertoRico.getAlbumCount(), puertoRico.getMaleAlbumCount(), puertoRico.getFemaleAlbumCount()))
                    .containsExactly(1, 1, 0);
            assertThat(puertoRico.getFemaleCount()).describedAs("the override still makes a female song").isEqualTo(1);

            // Latina: Selena, Bad Bunny and Guest Singer (no songs of her own), and their two albums
            var latina = ethnicities.getEthnicities(null, "plays", "desc").stream()
                    .filter(e -> "Latina".equals(e.getName())).findFirst().orElseThrow();
            assertThat(List.of(latina.getArtistCount(), latina.getMaleArtistCount(), latina.getFemaleArtistCount()))
                    .containsExactly(3, 1, 2);
            assertThat(List.of(latina.getAlbumCount(), latina.getMaleAlbumCount(), latina.getFemaleAlbumCount()))
                    .containsExactly(2, 1, 1);

            // English: The Static Hearts and Legacy Legend; albums by the album cascade (Silent Record and Legacy Collection)
            var english = languages.getLanguages(null, "plays", "desc").stream()
                    .filter(l -> "English".equals(l.getName())).findFirst().orElseThrow();
            assertThat(english.getArtistCount()).isEqualTo(2);
            assertThat(english.getAlbumCount()).isEqualTo(2);
        }
    }

    @Test
    void secondaryCatalogsSortByMaleCounts() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            LookupRepository lookups = new LookupRepository(db.jdbcTemplate);
            CatalogWinningPeriodService winning = new CatalogWinningPeriodService(db.jdbcTemplate);
            GenreService genres = new GenreService(mock(GenreRepository.class), lookups, db.jdbcTemplate, winning);
            SubGenreService subgenres = new SubGenreService(mock(SubGenreRepository.class), lookups, db.jdbcTemplate, winning);
            LanguageService languages = new LanguageService(mock(LanguageRepository.class), lookups, db.jdbcTemplate, winning);
            EthnicityService ethnicities = new EthnicityService(mock(EthnicityRepository.class), lookups, db.jdbcTemplate, winning);
            CountryService countries = new CountryService(db.jdbcTemplate, winning);

            CATALOG_KEYS.forEach((sort, value) -> {
                assertSorted(genres.getGenres(null, sort, "desc"), value, true, "genres " + sort);
                assertSorted(genres.getGenres(null, sort, "asc"), value, false, "genres " + sort);
                assertSorted(subgenres.getSubGenres(null, null, sort, "desc"), value, true, "subgenres " + sort);
                assertSorted(languages.getLanguages(null, sort, "desc"), value, true, "languages " + sort);
                assertSorted(ethnicities.getEthnicities(null, sort, "desc"), value, true, "ethnicities " + sort);
                assertSorted(countries.getCountries(null, sort, "desc"), value, true, "countries " + sort);
            });
        }
    }

    @Test
    void listenAndReleaseYearsSortByMaleCounts() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            YearService years = new YearService(db.jdbcTemplate);
            YEAR_KEYS.forEach((sort, value) -> {
                assertSorted(years.getListenYears(sort, "desc"), value, true, "listen years " + sort);
                assertSorted(years.getListenYears(sort, "asc"), value, false, "listen years " + sort);
                assertSorted(years.getReleaseYears(sort, "desc"), value, true, "release years " + sort);
            });
        }
    }

    private static <T, S> void assertSorted(List<T> items, Function<S, Number> value, boolean descending, String label) {
        assertThat(items).describedAs(label).isNotEmpty();
        @SuppressWarnings("unchecked")
        List<Long> numbers = items.stream().map(item -> {
            Number n = value.apply((S) item);
            return n == null ? 0L : n.longValue();
        }).toList();
        for (int i = 1; i < numbers.size(); i++) {
            assertThat(descending ? numbers.get(i - 1) >= numbers.get(i) : numbers.get(i - 1) <= numbers.get(i))
                    .describedAs(label + " at " + i + ": " + numbers).isTrue();
        }
    }
}
