package library.service;

import library.util.TimeFormatUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowCallbackHandler;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.BinaryOperator;
import java.util.function.IntUnaryOperator;
import java.util.function.LongFunction;

/**
 * The New vs known bar of a timeframe: its plays split into new artists, new songs by artists already known, and songs
 * already known. Every play is judged on its own day, so a day, a year and a decade all mean the same by "new".
 */
public final class NewVsKnown {

    /** An artist is new for this long after its first play. */
    private static final int ARTIST_YEARS = 2;
    /** A song is new for this long after its release... */
    private static final int RELEASE_YEARS = 2;
    /** ...or for this long after its first play, whenever it was released. */
    private static final int SONG_YEARS = 1;

    private static final String[] IDS = {"artists", "songs", "known"};
    private static final String[] LABELS = {"New artists", "New songs, artists you knew", "Songs you knew"};

    /** One part of the bar, {@code pct} for its width. */
    public record Part(String kind, double pct, String share, String title) {}

    private NewVsKnown() {
    }

    /**
     * Tells what each play was, from the first play of every song and artist and the release dates. {@code songKey} makes
     * a linked group one song, first played when its first version was; release dates stay per version. Not thread-safe:
     * it keeps the limits of the last day asked, so plays in date order are the fastest.
     */
    static final class Judge {
        private final IntUnaryOperator songKey;
        private final Map<Integer, String> firstSong = new HashMap<>(), firstArtist = new HashMap<>(), released = new HashMap<>();
        private final Map<Integer, Integer> artistOf = new HashMap<>();
        private String day, artistFrom, releaseFrom, songFrom;

        Judge(JdbcTemplate jdbcTemplate, IntUnaryOperator songKey) {
            this.songKey = songKey;
            BinaryOperator<String> earliest = (a, b) -> a.compareTo(b) <= 0 ? a : b;
            jdbcTemplate.query("SELECT f.song_id AS sid, s.artist_id AS aid, f.at, DATE(COALESCE(s.release_date, al.release_date)) AS released"
                    + " FROM (SELECT song_id, MIN(play_date) AS at FROM Play WHERE song_id IS NOT NULL GROUP BY song_id) f"
                    + " JOIN Song s ON s.id = f.song_id LEFT JOIN Album al ON al.id = s.album_id", (RowCallbackHandler) rs -> {
                        String at = rs.getString("at");
                        if (at == null) return;
                        int song = rs.getInt("sid"), artist = rs.getInt("aid");
                        firstSong.merge(songKey.applyAsInt(song), at, earliest);
                        firstArtist.merge(artist, at, earliest);
                        artistOf.put(song, artist);
                        released.put(song, rs.getString("released"));
                    });
        }

        /** What a play of {@code song} on {@code day} (yyyy-MM-dd) was: 0 new artist, 1 new song, 2 known song. */
        int kind(String day, int song) {
            if (!day.equals(this.day)) {
                LocalDate date = LocalDate.parse(day);
                this.day = day;
                artistFrom = date.minusYears(ARTIST_YEARS).toString();
                releaseFrom = date.minusYears(RELEASE_YEARS).toString();
                songFrom = date.minusYears(SONG_YEARS).toString();
            }
            if (since(firstArtist.get(artistOf.get(song)), artistFrom)) return 0;
            // A release after the play doesn't count
            String release = released.get(song);
            boolean justReleased = since(release, releaseFrom) && release.compareTo(day) <= 0;
            return justReleased || since(firstSong.get(songKey.applyAsInt(song)), songFrom) ? 1 : 2;
        }

        private static boolean since(String date, String from) {
            return date != null && date.compareTo(from) >= 0;
        }
    }

    /** The bar by plays, from the plays per kind. */
    static List<Part> byPlays(long[] plays) {
        return parts(plays, n -> String.format(Locale.US, "%,d", n) + (n == 1 ? " play" : " plays"));
    }

    /** The bar by time listened, from the seconds per kind. */
    static List<Part> byTime(long[] seconds) {
        return parts(seconds, TimeFormatUtils::formatTime);
    }

    /** The parts that have something, new artists first; empty when none do. */
    private static List<Part> parts(long[] amounts, LongFunction<String> label) {
        long total = amounts[0] + amounts[1] + amounts[2];
        List<Part> out = new ArrayList<>();
        for (int k = 0; k < 3; k++) {
            if (amounts[k] == 0) continue;
            String share = CatalogDetailService.pct2(amounts[k], total) + "%";
            out.add(new Part(IDS[k], Math.round(amounts[k] * 10000.0 / total) / 100.0, share,
                    LABELS[k] + ": " + label.apply(amounts[k]) + " · " + share));
        }
        return out;
    }
}
