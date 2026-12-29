package library.service;

import library.dto.CatalogCardStats;
import library.dto.TopItemsCard;
import library.service.CatalogWinningPeriodService.CatalogAttribute;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Stream;

/** The most played artist, album and song on each card of the catalog and year lists. */
final class TopItems {

    private record Named(String name, String artistName, Integer genderId) {}

    /** Plays per artist, album and song of one card. */
    static final class Tally {
        private final Map<Integer, Integer> artists = new HashMap<>();
        private final Map<Integer, Integer> albums = new HashMap<>();
        private final Map<Integer, Integer> songs = new HashMap<>();

        void add(int artistId, Integer albumId, int songId, int plays) {
            artists.merge(artistId, plays, Integer::sum);
            if (albumId != null) albums.merge(albumId, plays, Integer::sum);
            songs.merge(songId, plays, Integer::sum);
        }

        Integer topArtist() {
            return top(artists);
        }

        Integer topAlbum() {
            return top(albums);
        }

        Integer topSong() {
            return top(songs);
        }

        /** The id with the most plays, the lowest one on a tie; null without any. */
        private static Integer top(Map<Integer, Integer> plays) {
            return plays.entrySet().stream()
                    .min(Map.Entry.<Integer, Integer>comparingByValue().reversed().thenComparing(Map.Entry.comparingByKey()))
                    .map(Map.Entry::getKey).orElse(null);
        }
    }

    private TopItems() {
    }

    /** Sets the top artist, album and song of every catalog card in one pass over the played songs. */
    static void populate(JdbcTemplate jdbc, List<? extends CatalogCardStats> items, CatalogAttribute attribute) {
        if (items.isEmpty()) {
            return;
        }
        Map<String, Tally> tallies = new HashMap<>();
        jdbc.query("""
                SELECT CAST(%s AS TEXT) AS attr_key, s.id AS song_id, ar.id AS artist_id, al.id AS album_id, p.plays
                FROM (SELECT song_id, COUNT(*) AS plays FROM Play GROUP BY song_id) p
                JOIN Song s ON s.id = p.song_id JOIN Artist ar ON ar.id = s.artist_id LEFT JOIN Album al ON al.id = s.album_id
                """.formatted(attribute.expression()), (RowCallbackHandler) rs -> {
            String key = rs.getString("attr_key");
            if (key == null) return;
            int rawAlbumId = rs.getInt("album_id");
            Integer albumId = rs.wasNull() ? null : rawAlbumId;
            tallies.computeIfAbsent(key, k -> new Tally()).add(rs.getInt("artist_id"), albumId, rs.getInt("song_id"), rs.getInt("plays"));
        });
        for (CatalogCardStats item : items) {
            Tally tally = tallies.get(item.getCatalogKey());
            if (tally == null) continue;
            item.setTopArtistId(tally.topArtist());
            item.setTopAlbumId(tally.topAlbum());
            item.setTopSongId(tally.topSong());
        }
        name(jdbc, items);
    }

    /** Fills in the names, artists and genders behind the top ids already set on the cards. */
    static void name(JdbcTemplate jdbc, List<? extends TopItemsCard> items) {
        Map<Integer, Named> artists = load(jdbc, "SELECT ar.id, ar.name, ar.name AS artist_name, ar.gender_id FROM Artist ar WHERE ar.id",
                items.stream().map(TopItemsCard::getTopArtistId));
        Map<Integer, Named> albums = load(jdbc, "SELECT al.id, al.name, ar.name AS artist_name, ar.gender_id "
                + "FROM Album al JOIN Artist ar ON ar.id = al.artist_id WHERE al.id", items.stream().map(TopItemsCard::getTopAlbumId));
        Map<Integer, Named> songs = load(jdbc, "SELECT s.id, s.name, ar.name AS artist_name, "
                + "COALESCE(s.override_gender_id, ar.gender_id) AS gender_id "
                + "FROM Song s JOIN Artist ar ON ar.id = s.artist_id WHERE s.id", items.stream().map(TopItemsCard::getTopSongId));
        for (TopItemsCard item : items) {
            Named artist = artists.get(item.getTopArtistId()), album = albums.get(item.getTopAlbumId()), song = songs.get(item.getTopSongId());
            if (artist != null) {
                item.setTopArtistName(artist.name());
                item.setTopArtistGenderId(artist.genderId());
            }
            if (album != null) {
                item.setTopAlbumName(album.name());
                item.setTopAlbumArtistName(album.artistName());
                item.setTopAlbumGenderId(album.genderId());
            }
            if (song != null) {
                item.setTopSongName(song.name());
                item.setTopSongArtistName(song.artistName());
                item.setTopSongGenderId(song.genderId());
            }
        }
    }

    private static Map<Integer, Named> load(JdbcTemplate jdbc, String select, Stream<Integer> ids) {
        Collection<Integer> distinct = ids.filter(Objects::nonNull).distinct().toList();
        Map<Integer, Named> items = new HashMap<>();
        jdbc.query(select + " IN (SELECT value FROM json_each(?))", (RowCallbackHandler) rs -> items.put(rs.getInt("id"),
                new Named(rs.getString("name"), rs.getString("artist_name"), (Integer) rs.getObject("gender_id"))), distinct.toString());
        return items;
    }
}
