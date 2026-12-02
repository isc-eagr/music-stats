package library.service;

import jakarta.annotation.PostConstruct;
import library.dto.SavedFilterDTO;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.LocalDateTime;
import java.util.Base64;
import java.util.List;
import java.util.Properties;

/** Saved filters of the list pages, one row per page path and name in the saved_filter table. */
@Service
public class SavedFilterService {

    private static final Logger log = LoggerFactory.getLogger(SavedFilterService.class);
    private static final String LEGACY_KEY_PREFIX = "saved.";
    private static final int MAX_NAME_LENGTH = 80;
    private static final int MAX_PAGE_KEY_LENGTH = 120;
    private static final int MAX_QUERY_LENGTH = 12000;

    private final JdbcTemplate jdbcTemplate;
    private final Path legacyFile;

    public SavedFilterService(
            JdbcTemplate jdbcTemplate,
            @Value("${musicstats.saved-filters.legacy-file:C:/Music Stats DB/music-stats-saved-filters.properties}") String legacyFile) {
        this.jdbcTemplate = jdbcTemplate;
        this.legacyFile = Path.of(legacyFile);
    }

    @PostConstruct
    public void initialize() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS saved_filter (
                    page_key TEXT NOT NULL,
                    name TEXT NOT NULL,
                    query TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (page_key, name)
                )
                """);
        importLegacyFile();
    }

    public List<SavedFilterDTO> list(String pageKey) {
        String safePageKey = sanitizePageKey(pageKey);
        return jdbcTemplate.query(
                "SELECT page_key, name, query FROM saved_filter WHERE page_key = ? ORDER BY name COLLATE NOCASE, name",
                (rs, rowNum) -> new SavedFilterDTO(rs.getString(1), rs.getString(2), rs.getString(3)),
                safePageKey);
    }

    public SavedFilterDTO save(SavedFilterDTO request) {
        String pageKey = sanitizePageKey(request != null ? request.pageKey() : null);
        String name = sanitizeName(request != null ? request.name() : null);
        String query = sanitizeQuery(request != null ? request.query() : null);
        String now = LocalDateTime.now().toString();
        jdbcTemplate.update("""
                INSERT INTO saved_filter (page_key, name, query, created_at, updated_at) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (page_key, name) DO UPDATE SET query = excluded.query, updated_at = excluded.updated_at
                """, pageKey, name, query, now, now);
        return new SavedFilterDTO(pageKey, name, query);
    }

    public boolean delete(String pageKey, String name) {
        return jdbcTemplate.update("DELETE FROM saved_filter WHERE page_key = ? AND name = ?",
                sanitizePageKey(pageKey), sanitizeName(name)) > 0;
    }

    /**
     * One-time move off the old properties file (keys saved.base64(page).base64(name)). Rows already in the table
     * win, and the file is renamed to *.imported afterwards so filters deleted later never come back.
     */
    private void importLegacyFile() {
        if (!Files.exists(legacyFile)) {
            return;
        }
        try {
            Properties properties = new Properties();
            try (Reader reader = Files.newBufferedReader(legacyFile, StandardCharsets.UTF_8)) {
                properties.load(reader);
            }
            String now = LocalDateTime.now().toString();
            int imported = 0;
            for (String key : properties.stringPropertyNames()) {
                String[] parts = key.startsWith(LEGACY_KEY_PREFIX) ? key.substring(LEGACY_KEY_PREFIX.length()).split("\\.") : new String[0];
                if (parts.length != 2) {
                    log.warn("Skipping unreadable saved filter key {} in {}", key, legacyFile);
                    continue;
                }
                imported += jdbcTemplate.update(
                        "INSERT OR IGNORE INTO saved_filter (page_key, name, query, created_at, updated_at) VALUES (?, ?, ?, ?, ?)",
                        sanitizePageKey(decode(parts[0])), sanitizeName(decode(parts[1])), sanitizeQuery(properties.getProperty(key)), now, now);
            }
            Path done = legacyFile.resolveSibling(legacyFile.getFileName() + ".imported");
            Files.move(legacyFile, done, StandardCopyOption.REPLACE_EXISTING);
            log.info("Imported {} saved filters from {} into saved_filter; file renamed to {}", imported, legacyFile, done.getFileName());
        } catch (IOException | RuntimeException e) {
            log.warn("Could not import saved filters from {}; the file was left in place", legacyFile, e);
        }
    }

    private String sanitizePageKey(String value) {
        String pageKey = value == null ? "" : value.trim();
        if (pageKey.isEmpty() || pageKey.length() > MAX_PAGE_KEY_LENGTH || !pageKey.startsWith("/")) {
            throw new IllegalArgumentException("Invalid saved filter page.");
        }
        String normalized = pageKey.replaceAll("/+$", "");
        return normalized.isEmpty() ? "/" : normalized;
    }

    private String sanitizeName(String value) {
        String name = value == null ? "" : value.trim();
        if (name.isEmpty() || name.length() > MAX_NAME_LENGTH) {
            throw new IllegalArgumentException("Saved filter name must be 1-" + MAX_NAME_LENGTH + " characters.");
        }
        return name;
    }

    private String sanitizeQuery(String value) {
        String query = value == null ? "" : value.trim();
        if (query.startsWith("?")) {
            query = query.substring(1);
        }
        if (query.length() > MAX_QUERY_LENGTH) {
            throw new IllegalArgumentException("Saved filter query is too long.");
        }
        return query;
    }

    private static String decode(String value) {
        return new String(Base64.getUrlDecoder().decode(value), StandardCharsets.UTF_8);
    }
}
