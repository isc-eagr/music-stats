package library.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

/**
 * Empties the database's -wal file. SQLite moves its content into the database on its own but never shrinks the file,
 * so one big write leaves it at that size for good.
 */
@Service
public class DatabaseCheckpointService {

    /** Saves wait while the flush waits for open reads, so it gives up well before their 10 second limit. */
    private static final int MAX_WAIT_SECONDS = 3;

    private final JdbcTemplate jdbcTemplate;

    public DatabaseCheckpointService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    /** Moves everything into the database and empties the -wal file. Returns false when the database was in use. */
    public boolean flush() {
        return Boolean.TRUE.equals(jdbcTemplate.query(connection -> {
            var statement = connection.prepareStatement("PRAGMA wal_checkpoint(TRUNCATE)");
            statement.setQueryTimeout(MAX_WAIT_SECONDS);
            return statement;
        }, rs -> rs.next() && rs.getInt("busy") == 0));
    }
}
