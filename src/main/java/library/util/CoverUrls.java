package library.util;

import java.sql.ResultSet;
import java.sql.SQLException;

/**
 * The cover rule for a song anywhere in the app: the album's art first, then the song's own art
 * (single cover or gallery), and null when neither exists so the page shows the generic placeholder.
 * Albums show their own art (main image or gallery), else the placeholder.
 */
public final class CoverUrls {

    /** Select list for {@link #song(ResultSet)}: add it to a query that joins Song s and LEFT JOINs Album al. */
    public static final String SONG_COVER_COLUMNS_SQL =
            "s.id AS cover_song_id, s.album_id AS cover_album_id, "
                    + songHasImageSql("s") + " AS cover_song_img, " + albumHasImageSql("al") + " AS cover_album_img";

    private CoverUrls() {
    }

    /** 1 when the song has art of its own (single cover or a gallery image). */
    public static String songHasImageSql(String song) {
        return "CASE WHEN " + song + ".single_cover IS NOT NULL OR EXISTS (SELECT 1 FROM SongImage si WHERE si.song_id = "
                + song + ".id) THEN 1 ELSE 0 END";
    }

    /** 1 when the album has art (main image or a gallery image). */
    public static String albumHasImageSql(String album) {
        return "CASE WHEN " + album + ".image IS NOT NULL OR EXISTS (SELECT 1 FROM AlbumImage ai WHERE ai.album_id = "
                + album + ".id) THEN 1 ELSE 0 END";
    }

    /** 1 when the song's album has art, without joining Album. */
    public static String songAlbumHasImageSql(String song) {
        return "CASE WHEN EXISTS (SELECT 1 FROM Album cal WHERE cal.id = " + song + ".album_id AND (cal.image IS NOT NULL"
                + " OR EXISTS (SELECT 1 FROM AlbumImage ai WHERE ai.album_id = cal.id))) THEN 1 ELSE 0 END";
    }

    /** The song cover from the columns of {@link #SONG_COVER_COLUMNS_SQL}; null when there is no song or no art. */
    public static String song(ResultSet rs) throws SQLException {
        int songId = rs.getInt("cover_song_id");
        if (rs.wasNull()) return null;
        int albumId = rs.getInt("cover_album_id");
        Integer album = rs.wasNull() ? null : albumId;
        return song(songId, rs.getInt("cover_song_img") == 1, album, rs.getInt("cover_album_img") == 1);
    }

    /** Thumbnail for a song: album art, else the song's own art, else null. */
    public static String song(Integer songId, boolean songImage, Integer albumId, boolean albumImage) {
        if (albumId != null && albumImage) return album(albumId);
        if (songId != null && songImage) return "/songs/" + songId + "/image?thumbnail=true";
        return null;
    }

    /** Thumbnail for an album. */
    /**
     * One URL that applies the rule on the server (album art, then song art, 404 when neither), for lists that know
     * neither image flag; pair it with a generic cover the page shows when the image fails to load.
     */
    public static String songCover(Integer songId) {
        return "/songs/" + songId + "/cover?thumbnail=true";
    }

    public static String album(Integer albumId) {
        return "/albums/" + albumId + "/image?thumbnail=true";
    }
}
