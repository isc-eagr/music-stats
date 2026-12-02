package library;

import library.dto.SavedFilterDTO;
import library.service.SavedFilterService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class SavedFilterServiceTest {

    @TempDir
    Path tempDir;

    private SavedFilterService service(TestDatabaseSupport db, Path legacyFile) {
        SavedFilterService service = new SavedFilterService(db.jdbcTemplate, legacyFile.toString());
        service.initialize();
        return service;
    }

    @Test
    void savesFiltersToTheDatabaseSortedByNameIgnoringCase() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            SavedFilterService service = service(db, tempDir.resolve("missing.properties"));

            service.save(new SavedFilterDTO("/artists", "male pop", "gender=1&genre=2&sortby=plays"));
            service.save(new SavedFilterDTO("/artists/", "Female pop", "?gender=2&genre=2&sortby=plays"));
            service.save(new SavedFilterDTO("/songs", "Long songs", "lengthMin=240&sortby=length"));

            assertThat(service.list("/artists")).containsExactly(
                    new SavedFilterDTO("/artists", "Female pop", "gender=2&genre=2&sortby=plays"),
                    new SavedFilterDTO("/artists", "male pop", "gender=1&genre=2&sortby=plays"));
            assertThat(db.jdbcTemplate.queryForObject("SELECT COUNT(*) FROM saved_filter", Integer.class)).isEqualTo(3);
        }
    }

    @Test
    void savingAnExistingNameReplacesItsQuery() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            SavedFilterService service = service(db, tempDir.resolve("missing.properties"));

            service.save(new SavedFilterDTO("/artists", "Favorites", "genre=1"));
            service.save(new SavedFilterDTO("/artists", "Favorites", "genre=2"));

            assertThat(service.list("/artists")).containsExactly(new SavedFilterDTO("/artists", "Favorites", "genre=2"));
        }
    }

    @Test
    void deletesOnlyTheNamedFilterForThePage() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            SavedFilterService service = service(db, tempDir.resolve("missing.properties"));

            service.save(new SavedFilterDTO("/artists", "Favorites", "genre=1"));
            service.save(new SavedFilterDTO("/songs", "Favorites", "genre=1"));

            assertThat(service.delete("/artists", "Favorites")).isTrue();
            assertThat(service.delete("/artists", "Favorites")).isFalse();

            assertThat(service.list("/artists")).isEmpty();
            assertThat(service.list("/songs")).hasSize(1);
        }
    }

    @Test
    void rejectsInvalidPagesAndNames() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            SavedFilterService service = service(db, tempDir.resolve("missing.properties"));

            assertThatThrownBy(() -> service.save(new SavedFilterDTO("artists", "Favorites", "")))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> service.save(new SavedFilterDTO("/artists", "  ", "")))
                    .isInstanceOf(IllegalArgumentException.class);
        }
    }

    @Test
    void importsTheLegacyPropertiesFileOnceAndRenamesIt() throws Exception {
        Path legacyFile = tempDir.resolve("saved-filters.properties");
        Files.writeString(legacyFile, String.join("\n",
                "#Music Stats saved filters",
                legacyKey("/artists", "Atorada") + "=ageMax\\=40&sortby\\=plays",
                legacyKey("/weeks", "Test") + "=playsMin\\=1000",
                legacyKey("/songs", "Kept") + "=from\\=file",
                "saved.broken=ignored"), StandardCharsets.UTF_8);

        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            db.jdbcTemplate.update("INSERT INTO saved_filter VALUES ('/songs', 'Kept', 'from=db', 'x', 'x')");

            SavedFilterService service = service(db, legacyFile);

            assertThat(service.list("/artists")).containsExactly(new SavedFilterDTO("/artists", "Atorada", "ageMax=40&sortby=plays"));
            assertThat(service.list("/weeks")).containsExactly(new SavedFilterDTO("/weeks", "Test", "playsMin=1000"));
            assertThat(service.list("/songs")).containsExactly(new SavedFilterDTO("/songs", "Kept", "from=db"));
            assertThat(Files.exists(legacyFile)).isFalse();
            assertThat(Files.exists(tempDir.resolve("saved-filters.properties.imported"))).isTrue();

            // A deleted filter stays deleted on the next start, since the file was renamed.
            service.delete("/artists", "Atorada");
            assertThat(service(db, legacyFile).list("/artists")).isEmpty();
        }
    }

    private static String legacyKey(String pageKey, String name) {
        Base64.Encoder encoder = Base64.getUrlEncoder().withoutPadding();
        return "saved." + encoder.encodeToString(pageKey.getBytes(StandardCharsets.UTF_8))
                + "." + encoder.encodeToString(name.getBytes(StandardCharsets.UTF_8));
    }
}
