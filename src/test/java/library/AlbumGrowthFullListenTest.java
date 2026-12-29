package library;

import library.dto.AlbumFullListenStats;
import library.entity.Song;
import library.service.AlbumFullListenCalculator;
import library.service.AlbumFullListenCalculator.PeriodPlay;
import library.service.AppConfigService;
import library.service.AppConfigService.AlbumFullListenConfig;
import library.service.SongService;
import org.junit.jupiter.api.Test;

import java.sql.Date;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** An album that gets more songs later: each full listen is judged against the tracklist it had that day. */
class AlbumGrowthFullListenTest {

    private static final int ALBUM = 6;
    private static final AlbumFullListenConfig ALL_SONGS_NEEDED = new AlbumFullListenConfig(0, 0, 0, 0, 0, 0);

    @Test
    void listensBeforeTheNewSongsCountUnderTheOldTracklist() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create(ALL_SONGS_NEEDED)) {
            seedAlbum(db, 8);
            play(db, "2020-02-01", 1, 5);
            assertThat(stats(db).fullAlbumPlays()).isZero();

            db.jdbcTemplate.update("UPDATE Song SET album_added_date = '2020-11-27' WHERE id > 105");
            assertThat(stats(db)).isEqualTo(new AlbumFullListenStats("2020-02-01", "2020-02-01", 1));

            // From the day they were added, the new songs are needed too
            play(db, "2020-11-27", 1, 5);
            assertThat(stats(db).fullAlbumPlays()).isEqualTo(1);
            play(db, "2020-12-01", 1, 8);
            assertThat(stats(db)).isEqualTo(new AlbumFullListenStats("2020-02-01", "2020-12-01", 2));
        }
    }

    @Test
    void aLaterReleaseDateCountsUnlessAnAddedDateSaysOtherwise() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create(ALL_SONGS_NEEDED)) {
            seedAlbum(db, 8);
            play(db, "2020-02-01", 1, 5);
            db.jdbcTemplate.update("UPDATE Song SET release_date = '2020-11-27' WHERE id > 105");
            assertThat(stats(db).fullAlbumPlays()).isEqualTo(1);

            // On the album from day one, only released as a single later
            db.jdbcTemplate.update("UPDATE Song SET album_added_date = '2020-01-01' WHERE id = 106");
            assertThat(stats(db).fullAlbumPlays()).isZero();

            // An old B-side added in a reissue
            db.jdbcTemplate.update("UPDATE Song SET release_date = '2019-01-01', album_added_date = '2024-04-05' WHERE id > 105");
            assertThat(stats(db).fullAlbumPlays()).isEqualTo(1);
        }
    }

    @Test
    void aSongPlayedBeforeItsAddedDateIsPartOfTheAlbumFromThatPlay() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create(ALL_SONGS_NEEDED)) {
            seedAlbum(db, 6);
            db.jdbcTemplate.update("UPDATE Song SET album_added_date = '2020-11-27' WHERE id = 106");
            play(db, "2020-01-15", 6, 6);
            play(db, "2020-02-01", 1, 4);
            play(db, "2020-02-02", 5, 5);
            assertThat(stats(db).fullAlbumPlays()).isEqualTo(1);

            db.jdbcTemplate.update("UPDATE Play SET play_date = '2020-02-03 10:00' WHERE song_id = 106");
            db.jdbcTemplate.update("DELETE FROM Play WHERE song_id = 105");
            assertThat(stats(db).fullAlbumPlays()).isZero();
        }
    }

    @Test
    void theOldTracklistNeverAsksForMoreSongsThanToday() {
        // 6 songs need all 6, 10 songs need only 7: the six-song days must not get stricter than the ten-song rule
        try (TestDatabaseSupport db = TestDatabaseSupport.create(new AlbumFullListenConfig(0, 5, 0, 0, 0, 0))) {
            seedAlbum(db, 10);
            db.jdbcTemplate.update("UPDATE Song SET album_added_date = '2020-11-27' WHERE id > 106");
            play(db, "2020-02-01", 1, 5);
            assertThat(stats(db).fullAlbumPlays()).isEqualTo(1);
        }
    }

    /** Timeframe album comebacks read only the plays they need: they must find the listens the album page counts. */
    @Test
    void comebackListensMatchTheFullCountWhateverWasPlayedInBetween() {
        AlbumFullListenConfig rules = new AlbumFullListenConfig(0, 2, 0, 0, 0, 3);
        try (TestDatabaseSupport db = TestDatabaseSupport.create(rules)) {
            seedAlbum(db, 8);
            db.jdbcTemplate.update("UPDATE Song SET album_added_date = '2015-11-27' WHERE id > 106");
            db.jdbcTemplate.update("INSERT INTO Song (id, artist_id, album_id, name) VALUES (109, 1, ?, 'Track 1 (Remix)')", ALBUM);
            db.jdbcTemplate.update("UPDATE Album SET release_date = '2010-01-01' WHERE id = ?", ALBUM);
            AppConfigService config = mock(AppConfigService.class);
            when(config.getAlbumFullListenConfig()).thenReturn(rules);
            AlbumFullListenCalculator calculator = new AlbumFullListenCalculator(db.jdbcTemplate, config);
            int comebacks = 0;
            for (int seed = 0; seed < 60; seed++) {
                Random random = new Random(seed);
                db.jdbcTemplate.update("DELETE FROM Play");
                for (String day : List.of("2012-05-01", "2016-05-01", "2024-05-01", "2024-05-02")) {
                    // Album songs, its remix (skipped), another album's song and unmatched plays, some in the same minute
                    for (int i = 0; i < 24; i++) {
                        int pick = random.nextInt(14);
                        Integer song = pick == 13 ? null : Integer.valueOf(pick < 9 ? 101 + pick : pick < 11 ? 101 + i % 8 : 1);
                        db.jdbcTemplate.update("INSERT INTO Play (artist, album, song, play_date, song_id, account) VALUES ('a', 'b', 'c', ?, ?, 'vatito')",
                                day + (i < 12 ? " 10:" : " 23:") + (30 + i / 2), song);
                    }
                }
                LocalDate from = LocalDate.of(2024, 5, 1 + seed % 2), to = LocalDate.of(2024, 5, 2);
                List<PeriodPlay> plays = db.jdbcTemplate.query("SELECT s.id, s.album_id, s.name LIKE '%remix%' AS remix FROM Play p"
                        + " JOIN Song s ON s.id = p.song_id WHERE p.play_date >= ? ORDER BY p.play_date, p.id",
                        (rs, i) -> new PeriodPlay(rs.getInt("id"), rs.getObject("album_id", Integer.class), rs.getBoolean("remix")), from.toString());
                List<String> found = calculator.comebackListenTimes(plays, from, to, 5).get(ALBUM);
                AlbumFullListenStats stats = stats(db);
                if (found != null) {
                    assertThat(found).as("seed " + seed).hasSize(stats.fullAlbumPlays());
                    assertThat(found.getFirst()).startsWith(stats.firstFullListenDate());
                    assertThat(found.getLast()).startsWith(stats.lastFullListenDate());
                    comebacks++;
                } else if (stats.fullAlbumPlays() > 0) {
                    // Ruled out: nothing heard in full in the period, or nothing long enough before it
                    assertThat(stats.lastFullListenDate().compareTo(from.toString()) < 0
                            || stats.firstFullListenDate().compareTo("2019-05-02") > 0).as("seed " + seed).isTrue();
                }
            }
            assertThat(comebacks).isGreaterThan(5);
        }
    }

    @Test
    void savingASongKeepsItsAddedDateAndDropsItWhenTheAlbumChanges() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            SongService songService = new SongService(null, null, null, db.jdbcTemplate, null, null, null);
            int id = songService.createSong(Map.of("name", "Fever", "artistId", 1, "albumId", 1, "albumAddedDate", "27/11/2020"));
            assertThat(addedDate(db, id)).isEqualTo("2020-11-27");

            Song song = songService.getSongById(id).orElseThrow();
            assertThat(song.getAlbumAddedDateInput()).isEqualTo("27/11/2020");
            songService.saveSong(song);
            assertThat(addedDate(db, id)).isEqualTo("2020-11-27");

            song.setAlbumId(2);
            songService.saveSong(song);
            assertThat(addedDate(db, id)).isNull();

            song.setAlbumAddedDate(Date.valueOf("2023-05-06"));
            songService.saveSong(song);
            assertThat(addedDate(db, id)).isEqualTo("2023-05-06");

            song.setAlbumId(null);
            songService.saveSong(song);
            assertThat(addedDate(db, id)).isNull();
        }
    }

    private static void seedAlbum(TestDatabaseSupport db, int songs) {
        db.jdbcTemplate.update("DELETE FROM Play");
        db.jdbcTemplate.update("INSERT INTO Album (id, artist_id, name, release_date) VALUES (?, 1, 'Growing Album', '2020-01-01')", ALBUM);
        for (int track = 1; track <= songs; track++) {
            db.jdbcTemplate.update("INSERT INTO Song (id, artist_id, album_id, name, track_number) VALUES (?, 1, ?, ?, ?)",
                    100 + track, ALBUM, "Track " + track, track);
        }
    }

    private static void play(TestDatabaseSupport db, String date, int fromTrack, int toTrack) {
        for (int track = fromTrack; track <= toTrack; track++) {
            db.jdbcTemplate.update("INSERT INTO Play (artist, album, song, play_date, song_id, account) VALUES ('Selena', 'Growing Album', ?, ?, ?, 'vatito')",
                    "Track " + track, date + " 10:" + (10 + track), 100 + track);
        }
    }

    private static AlbumFullListenStats stats(TestDatabaseSupport db) {
        return db.albumRepository.findFullListenStatsForAlbum(ALBUM);
    }

    private static String addedDate(TestDatabaseSupport db, int songId) {
        return db.jdbcTemplate.queryForObject("SELECT album_added_date FROM Song WHERE id = ?", String.class, songId);
    }
}
