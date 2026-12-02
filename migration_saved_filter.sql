-- Migration: saved filters move from music-stats-saved-filters.properties into the database.
-- The app also creates this table at startup (SavedFilterService) and imports the old properties file
-- once, renaming it to music-stats-saved-filters.properties.imported, so running this by hand is optional.

CREATE TABLE IF NOT EXISTS saved_filter (
    page_key TEXT NOT NULL,
    name TEXT NOT NULL,
    query TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (page_key, name)
);
