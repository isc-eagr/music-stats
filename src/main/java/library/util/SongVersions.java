package library.util;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * The entry each linked song counts under when versions of a song count together. Songs that are not linked are their
 * own entry, and {@link #SEPARATE} (the "Combine linked songs" setting off) keeps every song on its own.
 */
public record SongVersions(Map<Integer, Integer> entryBySong) {

    public static final SongVersions SEPARATE = new SongVersions(Map.of());

    public int entryOf(int songId) {
        return entryBySong.getOrDefault(songId, songId);
    }

    /** Every version counted under the same entry as this song, itself included. */
    public List<Integer> versionsOf(int songId) {
        if (!entryBySong.containsKey(songId)) {
            return List.of(songId);
        }
        int entry = entryOf(songId);
        return entryBySong.keySet().stream().filter(id -> entryOf(id) == entry).sorted().toList();
    }

    /** The same songs with this one standing for its own versions, for pages that rank it by its own details. */
    public SongVersions seenFrom(int songId) {
        if (!entryBySong.containsKey(songId)) {
            return this;
        }
        int entry = entryOf(songId);
        return new SongVersions(entryBySong.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue() == entry ? songId : e.getValue())));
    }

    /**
     * WITH item {@code song_entry(song_id, entry_id)} holding the linked songs only: LEFT JOIN it as {@code se} and
     * read {@code COALESCE(se.entry_id, <song id>)}.
     */
    public String cte() {
        String rows = entryBySong.isEmpty() ? "SELECT NULL, NULL WHERE 0"
                : "VALUES " + entryBySong.entrySet().stream()
                        .map(e -> "(" + e.getKey() + "," + e.getValue() + ")").collect(Collectors.joining(","));
        return "song_entry(song_id, entry_id) AS MATERIALIZED (" + rows + ")";
    }

    /** WITH items ending in {@code play_totals(entry_id, play_count, first_play)}: all-time plays per entry. */
    public String playTotalsCte() {
        return cte() + """
            , song_totals AS MATERIALIZED (
                SELECT song_id, COUNT(*) AS play_count, MIN(play_date) AS first_play
                FROM Play WHERE song_id IS NOT NULL GROUP BY song_id
            ), play_totals AS MATERIALIZED (
                SELECT COALESCE(se.entry_id, t.song_id) AS entry_id, SUM(t.play_count) AS play_count,
                       MIN(t.first_play) AS first_play
                FROM song_totals t LEFT JOIN song_entry se ON se.song_id = t.song_id
                GROUP BY 1
            )""";
    }
}
