package library.service;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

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
     * What a play on {@code day} was: 0 new artist, 1 new song, 2 known song. {@code firstSong} and {@code firstArtist}
     * are play dates and {@code released} a date, all starting with yyyy-MM-dd; a release after the play doesn't count.
     */
    static int kind(LocalDate day, String firstSong, String firstArtist, String released) {
        if (since(firstArtist, day.minusYears(ARTIST_YEARS))) return 0;
        boolean justReleased = since(released, day.minusYears(RELEASE_YEARS)) && released.compareTo(day.toString()) <= 0;
        return justReleased || since(firstSong, day.minusYears(SONG_YEARS)) ? 1 : 2;
    }

    private static boolean since(String date, LocalDate from) {
        return date != null && date.compareTo(from.toString()) >= 0;
    }

    /** The parts with plays out of the plays per kind, new artists first; empty without plays. */
    static List<Part> parts(long[] plays) {
        long total = plays[0] + plays[1] + plays[2];
        List<Part> out = new ArrayList<>();
        for (int k = 0; k < 3; k++) {
            if (plays[k] == 0) continue;
            String share = CatalogDetailService.pct2(plays[k], total) + "%";
            out.add(new Part(IDS[k], Math.round(plays[k] * 10000.0 / total) / 100.0, share,
                    LABELS[k] + ": " + String.format(Locale.US, "%,d", plays[k]) + (plays[k] == 1 ? " play · " : " plays · ") + share));
        }
        return out;
    }
}
