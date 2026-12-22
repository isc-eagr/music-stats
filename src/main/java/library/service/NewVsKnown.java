package library.service;

import library.service.TimeframeDetailService.Leader;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.function.IntFunction;

/**
 * The New vs known card of a timeframe: its plays split into artists first played inside the period, new songs by artists
 * played before it, and songs already known, with the comparison period's split and the share of new music per slice.
 */
public final class NewVsKnown {

    private static final int LISTED = 3;
    private static final String[] IDS = {"artists", "songs", "known"};
    private static final String[] LABELS = {"New artists", "New songs, artists you knew", "Songs you knew"};

    /** Plays of one song in one slice (-1 = no slice); {@code kind} is 0 new artist, 1 new song, 2 known song. */
    record Item(int kind, int slice, int artist, int song, long plays, int gender) {}
    /** One slice under the chart: {label, full name, page link (null for hours)}. */
    record SliceInfo(String label, String name, String href) {}

    /** One part of a period's bar, {@code pct} for its width. */
    public record Part(String kind, double pct, String share, String title) {}
    public record Row(String label, List<Part> parts) {}
    /** Plays with their share of the period, male share, distinct songs and artists of one kind, with its most played artists. */
    public record Kind(String id, String label, String plays, String share, String male, String counts, List<Leader> top) {}
    /** One slice's column: the three parts in % and the share of new music, null / empty without plays. */
    public record Slice(String label, String href, List<Part> parts, String share, String title) {}
    public record Card(List<Row> rows, List<Kind> kinds, String sliceCaption, List<Slice> slices) {}

    private NewVsKnown() {
    }

    /** {@code firstSong} and {@code firstArtist} are play dates; anything first played on or after {@code from} is new. */
    static int kind(String from, String firstSong, String firstArtist) {
        if (firstArtist != null && firstArtist.compareTo(from) >= 0) return 0;
        return firstSong != null && firstSong.compareTo(from) >= 0 ? 1 : 2;
    }

    static Card card(String name, List<Item> items, String compName, List<Item> before, String step, List<SliceInfo> slices,
                     IntFunction<Leader> artist) {
        List<Row> rows = new ArrayList<>();
        rows.add(new Row(name, parts(totals(items))));
        if (!before.isEmpty()) rows.add(new Row(compName, parts(totals(before))));

        List<Kind> kinds = new ArrayList<>();
        for (int k = 0; k < 3; k++) {
            final int kind = k;
            List<Item> of = items.stream().filter(i -> i.kind() == kind).toList();
            long plays = 0;
            long[] by = new long[3];
            Set<Integer> songs = new HashSet<>();
            Map<Integer, Long> artists = new HashMap<>();
            for (Item i : of) {
                plays += i.plays();
                if (i.gender() >= 0) by[i.gender()] += i.plays();
                songs.add(i.song());
                artists.merge(i.artist(), i.plays(), Long::sum);
            }
            List<Leader> top = artists.entrySet().stream().sorted(Map.Entry.<Integer, Long>comparingByValue().reversed()
                    .thenComparing(Map.Entry.comparingByKey())).limit(LISTED).map(e -> {
                        Leader l = artist.apply(e.getKey());
                        return new Leader(l.id(), l.name(), null, fmt(e.getValue()), l.gender(), l.href(), l.img());
                    }).toList();
            kinds.add(new Kind(IDS[k], LABELS[k], fmt(plays), CatalogDetailService.pct2(plays, items.stream().mapToLong(Item::plays).sum()) + "%", plays == 0 ? null : fmt(by[0]) + " male · " + CatalogDetailService.malePct2(by) + "%",
                    count(songs.size(), "song") + " · " + count(artists.size(), "artist"), top));
        }

        long[][] perSlice = new long[slices.size()][3];
        for (Item i : items) if (i.slice() >= 0) perSlice[i.slice()][i.kind()] += i.plays();
        List<Slice> out = new ArrayList<>();
        for (int i = 0; i < slices.size(); i++) {
            SliceInfo s = slices.get(i);
            long[] v = perSlice[i];
            long total = v[0] + v[1] + v[2], fresh = v[0] + v[1];
            if (total == 0) {
                out.add(new Slice(s.label(), null, List.of(), null, s.name() + ": no plays"));
                continue;
            }
            String share = CatalogDetailService.pct2(fresh, total);
            out.add(new Slice(s.label(), s.href(), parts(v), share, s.name() + ": " + fmt(fresh) + " of " + fmt(total) + " plays were new music · "
                    + share + "% (" + fmt(v[0]) + " new artists, " + fmt(v[1]) + " new songs)"));
        }
        String unit = step.substring(0, step.length() - 1);
        return new Card(rows, kinds, unit.substring(0, 1).toUpperCase(Locale.ROOT) + unit.substring(1) + " by " + unit + " · share that was new music", out);
    }

    private static long[] totals(List<Item> items) {
        long[] v = new long[3];
        for (Item i : items) v[i.kind()] += i.plays();
        return v;
    }

    /** The parts with plays, new artists first. */
    private static List<Part> parts(long[] v) {
        long total = v[0] + v[1] + v[2];
        List<Part> out = new ArrayList<>();
        for (int k = 0; k < 3; k++) {
            if (v[k] == 0) continue;
            String share = CatalogDetailService.pct2(v[k], total) + "%";
            out.add(new Part(IDS[k], Math.round(v[k] * 10000.0 / total) / 100.0, share, LABELS[k] + ": " + fmt(v[k]) + " plays · " + share));
        }
        return out;
    }

    private static String count(long n, String noun) {
        return fmt(n) + " " + noun + (n == 1 ? "" : "s");
    }

    private static String fmt(long n) {
        return String.format(Locale.US, "%,d", n);
    }
}
