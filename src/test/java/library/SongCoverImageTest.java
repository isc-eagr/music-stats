package library;

import library.service.SongService;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** /songs/{id}/cover (album art, then the song's own art) and /songs/{id}/image (the song's own art first). */
class SongCoverImageTest {

    private static final byte[] ALBUM = {1};
    private static final byte[] ALBUM_GALLERY = {2};
    private static final byte[] SINGLE = {3};
    private static final byte[] SONG_GALLERY = {4};

    @Test
    void coverPicksAlbumArtThenSongArtThenNothing() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            SongService service = new SongService(null, null, null, db.jdbcTemplate, null, null, null);
            Map<String, Object> song = db.jdbcTemplate.queryForMap("SELECT id, album_id FROM Song WHERE album_id IS NOT NULL LIMIT 1");
            int songId = ((Number) song.get("id")).intValue();
            int albumId = ((Number) song.get("album_id")).intValue();
            db.jdbcTemplate.update("UPDATE Song SET single_cover = NULL WHERE id = ?", songId);
            db.jdbcTemplate.update("UPDATE Album SET image = NULL WHERE id = ?", albumId);
            db.jdbcTemplate.update("DELETE FROM SongImage WHERE song_id = ?", songId);
            db.jdbcTemplate.update("DELETE FROM AlbumImage WHERE album_id = ?", albumId);

            assertThat(service.getSongCover(songId)).as("no art at all: the page shows the generic note").isNull();

            db.jdbcTemplate.update("INSERT INTO SongImage (song_id, image, display_order) VALUES (?, ?, 0)", songId, SONG_GALLERY);
            assertThat(service.getSongCover(songId)).isEqualTo(SONG_GALLERY);
            db.jdbcTemplate.update("UPDATE Song SET single_cover = ? WHERE id = ?", SINGLE, songId);
            assertThat(service.getSongCover(songId)).isEqualTo(SINGLE);

            db.jdbcTemplate.update("INSERT INTO AlbumImage (album_id, image, display_order) VALUES (?, ?, 0)", albumId, ALBUM_GALLERY);
            assertThat(service.getSongCover(songId)).as("album gallery art beats the song's own").isEqualTo(ALBUM_GALLERY);
            db.jdbcTemplate.update("UPDATE Album SET image = ? WHERE id = ?", ALBUM, albumId);
            assertThat(service.getSongCover(songId)).isEqualTo(ALBUM);

            assertThat(service.getSongImage(songId)).as("the song's own image endpoint stays song-first").isEqualTo(SINGLE);
        }
    }

    @Test
    void songImageFallsBackToTheAlbumGallery() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            SongService service = new SongService(null, null, null, db.jdbcTemplate, null, null, null);
            Map<String, Object> song = db.jdbcTemplate.queryForMap("SELECT id, album_id FROM Song WHERE album_id IS NOT NULL LIMIT 1");
            int songId = ((Number) song.get("id")).intValue();
            int albumId = ((Number) song.get("album_id")).intValue();
            db.jdbcTemplate.update("UPDATE Song SET single_cover = NULL WHERE id = ?", songId);
            db.jdbcTemplate.update("UPDATE Album SET image = NULL WHERE id = ?", albumId);
            db.jdbcTemplate.update("DELETE FROM SongImage WHERE song_id = ?", songId);
            db.jdbcTemplate.update("DELETE FROM AlbumImage WHERE album_id = ?", albumId);
            db.jdbcTemplate.update("INSERT INTO AlbumImage (album_id, image, display_order) VALUES (?, ?, 0)", albumId, ALBUM_GALLERY);

            assertThat(service.getSongImage(songId)).isEqualTo(ALBUM_GALLERY);
        }
    }
}
