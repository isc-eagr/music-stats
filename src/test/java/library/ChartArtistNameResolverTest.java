package library;

import library.util.ChartArtistNameResolver;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class ChartArtistNameResolverTest {

    @Test
    void matchesTheWholeCreditFirstThenTheLeadArtistIgnoringCaseAndAccents() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            db.jdbcTemplate.update("INSERT INTO Artist (id, name, gender_id, is_band, organized) VALUES (20, 'Earth, Wind & Fire', 1, 1, 0)");
            db.jdbcTemplate.update("INSERT INTO Artist (id, name, gender_id, is_band, organized) VALUES (21, 'Beyoncé', 2, 0, 0)");
            ChartArtistNameResolver resolver = ChartArtistNameResolver.load(db.jdbcTemplate);

            assertThat(resolver.resolve("  selena ")).isEqualTo(new ChartArtistNameResolver.ArtistRef(1, "Selena", "gender-female", true));
            assertThat(resolver.nameOf(21)).isEqualTo("Beyoncé");
            assertThat(resolver.resolve("Bad Bunny Featuring Drake").id()).isEqualTo(2);
            assertThat(resolver.resolve("Bad Bunny feat. Drake").id()).isEqualTo(2);
            assertThat(resolver.resolve("Bad Bunny & Selena").id()).isEqualTo(2);
            assertThat(resolver.resolve("Bad Bunny x Selena").id()).isEqualTo(2);
            assertThat(resolver.resolve("Earth, Wind & Fire").id()).isEqualTo(20);
            assertThat(resolver.resolve("BEYONCE Featuring Jay-Z").id()).isEqualTo(21);
            assertThat(resolver.resolve("Somebody Featuring Selena")).isNull();
            assertThat(resolver.resolve("Nobody In The Library")).isNull();
            assertThat(resolver.resolve(null)).isNull();
        }
    }

    @Test
    void aNameSharedByTwoLibraryArtistsNeverMatches() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            db.jdbcTemplate.update("INSERT INTO Artist (id, name, gender_id, is_band, organized) VALUES (20, 'SELENA', 1, 0, 0)");

            assertThat(ChartArtistNameResolver.load(db.jdbcTemplate).resolve("Selena")).isNull();
        }
    }
}
