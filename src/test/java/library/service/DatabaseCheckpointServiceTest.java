package library.service;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.jdbc.core.JdbcTemplate;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assertions.assertTimeout;

class DatabaseCheckpointServiceTest {

    @TempDir
    Path directory;

    private final HikariDataSource pool = new HikariDataSource();
    private JdbcTemplate jdbc;
    private DatabaseCheckpointService service;
    private String url;
    private Path wal;

    @BeforeEach
    void createDatabase() {
        Path database = directory.resolve("music-stats.db");
        wal = Path.of(database + "-wal");
        // Same settings as application.properties; one connection, so its settings can be checked after a flush
        url = "jdbc:sqlite:" + database + "?busy_timeout=10000&journal_mode=WAL";
        pool.setJdbcUrl(url);
        pool.setMaximumPoolSize(1);
        jdbc = new JdbcTemplate(pool);
        service = new DatabaseCheckpointService(jdbc);
        jdbc.execute("CREATE TABLE Song (id INTEGER PRIMARY KEY, image BLOB)");
        jdbc.update("INSERT INTO Song VALUES (1, zeroblob(8000000))");
    }

    @AfterEach
    void closePool() {
        pool.close();
    }

    @Test
    void emptiesTheWalFileAndKeepsTheData() throws Exception {
        assertThat(Files.size(wal)).isGreaterThan(8_000_000);

        assertThat(service.flush()).isTrue();

        assertThat(Files.size(wal)).isZero();
        assertThat(jdbc.queryForObject("SELECT length(image) FROM Song", Integer.class)).isEqualTo(8_000_000);
        assertThat(jdbc.queryForObject("PRAGMA integrity_check", String.class)).isEqualTo("ok");
        assertThat(service.flush()).as("nothing left to flush").isTrue();
    }

    @Test
    void givesUpQuicklyWhileAPageIsReadingAndWorksOnTheNextTry() throws Exception {
        try (Connection reader = DriverManager.getConnection(url)) {
            reader.setAutoCommit(false);
            try (var statement = reader.createStatement(); var rows = statement.executeQuery("SELECT id FROM Song")) {
                assertThat(rows.next()).isTrue();
                jdbc.update("INSERT INTO Song VALUES (2, zeroblob(10))");

                assertTimeout(Duration.ofSeconds(8), () -> assertThat(service.flush()).isFalse());
            }
            reader.rollback();
        }
        assertThat(jdbc.queryForObject("PRAGMA busy_timeout", Integer.class))
            .as("the short wait is only for the flush").isEqualTo(10_000);

        assertThat(service.flush()).isTrue();
        assertThat(Files.size(wal)).isZero();
        assertThat(jdbc.queryForObject("SELECT COUNT(*) FROM Song", Integer.class)).isEqualTo(2);
    }
}
