-- Migration: "Added to album" date on songs
-- When a song joined its album, for songs added after the album came out (deluxe editions, reissues).
-- Full listens are judged against the tracklist the album had on the day of the listen.
-- NULL: the song's own release date counts when it is later than the album's, otherwise it was there from day one.
-- Run this once, before starting the version of the app that uses it.

ALTER TABLE Song ADD COLUMN album_added_date DATE;
