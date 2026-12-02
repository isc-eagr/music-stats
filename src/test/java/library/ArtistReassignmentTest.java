package library;

import library.entity.Album;
import library.entity.Song;
import library.service.AlbumService;
import library.service.SongService;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Changing the artist from the song / album edit form keeps songs and plays consistent. */
class ArtistReassignmentTest {

    @Test
    void songArtistChangeRenamesItsPlaysAndMatchesUnmatchedOnes() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            // An unmatched play that only fits once the song belongs to Bad Bunny
            db.jdbcTemplate.update("INSERT INTO Play (id, artist, album, song, play_date, song_id, account) "
                    + "VALUES (100, 'Bad Bunny', NULL, 'Standalone Jam', '2024-06-01 10:00:00', NULL, 'vatito')");
            SongService songService = new SongService(null, null, null, db.jdbcTemplate, null, null, null);

            Song song = new Song();
            song.setId(5);
            song.setName("Standalone Jam");
            song.setArtistId(2);
            song.setIsSingle(true);
            songService.saveSong(song);

            assertThat(db.jdbcTemplate.queryForObject("SELECT artist_id FROM Song WHERE id = 5", Integer.class)).isEqualTo(2);
            assertThat(db.jdbcTemplate.queryForList("SELECT DISTINCT artist FROM Play WHERE song_id = 5", String.class))
                    .containsExactly("Bad Bunny");
            assertThat(db.jdbcTemplate.queryForObject("SELECT song_id FROM Play WHERE id = 100", Integer.class)).isEqualTo(5);
        }
    }

    @Test
    void albumArtistChangeMovesTheOldArtistsSongsButKeepsGuestTracks() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            db.jdbcTemplate.update("INSERT INTO Song (id, artist_id, album_id, name) VALUES (50, 4, 1, 'Guest Track')");
            db.jdbcTemplate.update("INSERT INTO Play (id, artist, album, song, play_date, song_id, account) "
                    + "VALUES (101, 'Guest Singer', 'Amor Prohibido', 'Guest Track', '2024-06-01 10:00:00', 50, 'vatito')");
            AlbumService albumService = new AlbumService(null, null, null, db.jdbcTemplate, null);

            Album album = new Album();
            album.setId(1);
            album.setName("Amor Prohibido");
            album.setArtistId(2);
            albumService.saveAlbum(album);

            assertThat(db.jdbcTemplate.queryForObject("SELECT artist_id FROM Album WHERE id = 1", Integer.class)).isEqualTo(2);
            assertThat(db.jdbcTemplate.queryForList("SELECT artist_id FROM Song WHERE album_id = 1 ORDER BY id", Integer.class))
                    .isEqualTo(List.of(2, 2, 4));
            assertThat(db.jdbcTemplate.queryForList("SELECT DISTINCT artist FROM Play WHERE song_id IN (1, 2)", String.class))
                    .containsExactly("Bad Bunny");
            assertThat(db.jdbcTemplate.queryForObject("SELECT artist FROM Play WHERE id = 101", String.class))
                    .isEqualTo("Guest Singer");
        }
    }
}
