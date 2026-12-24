package library.service;

import library.util.CoverUrls;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

/**
 * The "Top of" lists shared by the timeframe and secondary catalog detail pages: top artists, albums and songs by
 * plays, each as All / Male / Female lists with a gender-coloured bar.
 */
public final class TopLists {

    public static final int SIZE = 50;

    public record TopRow(int rank, String name, String sub, String plays, int barPct, String gender, String href, String img) {}
    /** The Artists / Albums / Songs list with the page's filters, whole and per gender (null = that list can't show it). */
    public record ListLinks(String all, String male, String female) {}
    public record TopColumn(String title, String note, ListLinks links, List<TopRow> all, List<TopRow> male, List<TopRow> female) {}

    private TopLists() {
    }

    /** Adds {@code plays} to an id's total, keeping the first gender bucket seen; insertion order breaks ties. */
    public static void add(Map<Integer, long[]> totals, Integer id, long plays, int gender) {
        if (id == null || plays <= 0) return;
        totals.computeIfAbsent(id, x -> new long[]{0, gender})[0] += plays;
    }

    public static Map<Integer, long[]> totals() {
        return new LinkedHashMap<>();
    }

    /**
     * One column from {id: {plays, gender bucket}} totals. {@code name} gives {name, sub} for an id; {@code hrefBase}
     * is "/artists/", "/albums/" or "/songs/" and picks the thumbnail; {@code links} are the lists its title opens.
     */
    public static TopColumn column(String title, Map<Integer, long[]> totals, Function<Integer, String[]> name, String hrefBase,
                                   ListLinks links) {
        List<List<TopRow>> lists = new ArrayList<>();
        for (int g = -1; g <= 1; g++) {
            final int filter = g;
            List<Map.Entry<Integer, long[]>> top = totals.entrySet().stream()
                    .filter(e -> filter < 0 || e.getValue()[1] == filter)
                    .sorted(Comparator.comparingLong(e -> -e.getValue()[0])).limit(SIZE).toList();
            long max = top.isEmpty() ? 0 : top.get(0).getValue()[0];
            List<TopRow> list = new ArrayList<>();
            for (int i = 0; i < top.size(); i++) {
                var e = top.get(i);
                String[] n = name.apply(e.getKey());
                long plays = e.getValue()[0];
                list.add(new TopRow(i + 1, n[0], n[1], String.format(Locale.US, "%,d", plays), pct(plays, max),
                        genderCode((int) e.getValue()[1]), hrefBase + e.getKey(), image(hrefBase, e.getKey())));
            }
            lists.add(list);
        }
        long maleTop10 = lists.get(0).stream().limit(10).filter(r -> "m".equals(r.gender())).count();
        String note = maleTop10 == 0 ? "no men in the top 10" : maleTop10 + " male in the top 10";
        return new TopColumn(title, note, links, lists.get(0), lists.get(1), lists.get(2));
    }

    /** "44 of your top 50 artists are male" from the artist column, null when it is empty. */
    public static String maleNote(TopColumn artists) {
        if (artists.all().isEmpty()) return null;
        long male = artists.all().stream().filter(r -> "m".equals(r.gender())).count();
        return male + " of your top " + artists.all().size() + " artists are male";
    }

    static String genderCode(int bucket) {
        return bucket == 0 ? "m" : bucket == 1 ? "f" : "o";
    }

    private static String image(String hrefBase, int id) {
        return "/songs/".equals(hrefBase) ? CoverUrls.songCover(id) : hrefBase + id + "/image?thumbnail=true";
    }

    private static int pct(long v, long max) {
        return max == 0 ? 0 : (int) Math.max(v > 0 ? 2 : 0, Math.round(v * 100.0 / max));
    }
}
