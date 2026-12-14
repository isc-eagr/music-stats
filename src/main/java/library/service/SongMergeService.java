package library.service;

import org.springframework.dao.EmptyResultDataAccessException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Merges one song (the source) into another (the destination): the destination keeps its id,
 * takes whichever fields and lists the user picked from the source, receives all of the source's
 * plays and chart rows, and the source is deleted.
 */
@Service
public class SongMergeService {

    private enum Kind { TEXT, ARTIST, ALBUM, DATE, LENGTH, FLAG, LOOKUP, IMAGE }

    private record FieldDef(String key, String label, String column, Kind kind, String lookupTable) {
        FieldDef(String key, String label, String column, Kind kind) {
            this(key, label, column, kind, null);
        }
    }

    private static final List<FieldDef> FIELDS = List.of(
            new FieldDef("name", "Name", "name", Kind.TEXT),
            new FieldDef("artist", "Artist", "artist_id", Kind.ARTIST),
            new FieldDef("album", "Album", "album_id", Kind.ALBUM),
            new FieldDef("trackNumber", "Track number", "track_number", Kind.TEXT),
            new FieldDef("releaseDate", "Release date", "release_date", Kind.DATE),
            new FieldDef("length", "Length", "length_seconds", Kind.LENGTH),
            new FieldDef("single", "Single", "is_single", Kind.FLAG),
            new FieldDef("organized", "Organized", "organized", Kind.FLAG),
            new FieldDef("gender", "Gender override", "override_gender_id", Kind.LOOKUP, "Gender"),
            new FieldDef("ethnicity", "Ethnicity override", "override_ethnicity_id", Kind.LOOKUP, "Ethnicity"),
            new FieldDef("genre", "Genre override", "override_genre_id", Kind.LOOKUP, "Genre"),
            new FieldDef("subgenre", "Subgenre override", "override_subgenre_id", Kind.LOOKUP, "SubGenre"),
            new FieldDef("language", "Language override", "override_language_id", Kind.LOOKUP, "Language"),
            new FieldDef("cover", "Cover image", "single_cover", Kind.IMAGE)
    );

    public static final String LIST_TAGS = "tags";
    public static final String LIST_FEATURED = "featured";
    public static final String LIST_GALLERY = "gallery";
    public static final String LIST_LINKED = "linked";

    /** Chart and countdown tables whose rows follow the plays to the destination. */
    private static final List<String> SONG_REFERENCE_TABLES = List.of(
            "ChartEntry", "billboard_hot100_entry", "billboard_hot100_debut", "trl_debut", "vatos_cuntdown_entry"
    );

    /** coverUrl: album art first, the song's own art when the album has none (the page falls back on load errors). */
    public record SongSummary(int id, String name, String artistName, String albumName, int playCount, String coverUrl,
                              String coverFallbackUrl) {}

    /** One scalar field: display values for each side; imageUrl is set only for the cover row. */
    public record FieldOption(String key, String label, String destination, String source,
                              String destinationImageUrl, String sourceImageUrl, boolean same) {}

    public record ListItem(int id, String label, String imageUrl) {}

    public record ListOption(String key, String label, List<ListItem> destination, List<ListItem> source, boolean same) {}

    public record MergePreview(SongSummary destination, SongSummary source, List<FieldOption> fields,
                               List<ListOption> lists, int sourceChartRows) {}

    public record ListChoice(boolean destination, boolean source) {}

    public record MergeRequest(Integer sourceId, Set<String> sourceFields, Map<String, ListChoice> lists) {}

    /**
     * linkChangedSongIds: songs whose link groups changed, so the caller can refresh combined charts.
     * staleChartWeeks: weekly charts that now differ from their plays and wait for a regeneration (app banner).
     * periodChartsToReview: seasonal / yearly periods whose hand-made chart no longer lines up with its plays (app banner).
     */
    public record MergeResult(int movedPlays, int movedChartRows, Set<Integer> linkChangedSongIds, int staleChartWeeks,
                              int periodChartsToReview) {}

    private final JdbcTemplate jdbcTemplate;
    private final SongLinkService songLinkService;
    private final ChartService chartService;

    public SongMergeService(JdbcTemplate jdbcTemplate, SongLinkService songLinkService, ChartService chartService) {
        this.jdbcTemplate = jdbcTemplate;
        this.songLinkService = songLinkService;
        this.chartService = chartService;
    }

    public MergePreview preview(int destinationId, int sourceId) {
        validatePair(destinationId, sourceId);
        Map<String, Object> dest = loadSong(destinationId);
        Map<String, Object> src = loadSong(sourceId);

        List<FieldOption> fields = new ArrayList<>();
        for (FieldDef field : FIELDS) {
            Object destValue = field.kind() == Kind.FLAG ? flag(dest.get(field.column())) : dest.get(field.column());
            Object srcValue = field.kind() == Kind.FLAG ? flag(src.get(field.column())) : src.get(field.column());
            if (destValue == null && srcValue == null) {
                continue;
            }
            if (field.kind() == Kind.IMAGE) {
                boolean same = destValue != null && srcValue != null
                        && java.util.Arrays.equals((byte[]) destValue, (byte[]) srcValue);
                fields.add(new FieldOption(field.key(), field.label(),
                        destValue != null ? "Cover" : null, srcValue != null ? "Cover" : null,
                        destValue != null ? "/songs/" + destinationId + "/image?thumbnail=true" : null,
                        srcValue != null ? "/songs/" + sourceId + "/image?thumbnail=true" : null,
                        same));
                continue;
            }
            fields.add(new FieldOption(field.key(), field.label(),
                    display(field, destValue), display(field, srcValue), null, null,
                    Objects.equals(normalize(destValue), normalize(srcValue))));
        }

        List<ListOption> lists = new ArrayList<>();
        addList(lists, LIST_TAGS, "Tags", tags(destinationId), tags(sourceId));
        addList(lists, LIST_FEATURED, "Featured artists", featuredArtists(destinationId), featuredArtists(sourceId));
        addList(lists, LIST_GALLERY, "Gallery images", gallery(destinationId), gallery(sourceId));
        addList(lists, LIST_LINKED, "Linked songs",
                linkedSongs(destinationId, destinationId, sourceId), linkedSongs(sourceId, destinationId, sourceId));

        return new MergePreview(summary(destinationId, dest), summary(sourceId, src), fields, lists,
                countChartRows(sourceId));
    }

    @Transactional
    public MergeResult merge(int destinationId, MergeRequest request) {
        if (request == null || request.sourceId() == null) {
            throw new IllegalArgumentException("Pick a song to merge");
        }
        int sourceId = request.sourceId();
        validatePair(destinationId, sourceId);
        loadSong(destinationId);
        loadSong(sourceId);
        Set<String> sourceFields = request.sourceFields() != null ? request.sourceFields() : Set.of();
        Map<String, ListChoice> lists = request.lists() != null ? request.lists() : Map.of();

        // Weekly charts that could change: the source's weeks, plus all of this song's weeks when its album changes
        List<Integer> chartSongIds = sourceFields.contains("album") ? List.of(sourceId, destinationId) : List.of(sourceId);
        List<String> chartWeeks = chartService.getWeeklyChartKeysTouchingSongs(chartSongIds);
        Map<Integer, ChartService.PeriodChartSnapshot> periodCharts = chartService.snapshotPeriodChartsTouchingSongs(chartSongIds);

        // 1. Fields picked from the source overwrite the destination's
        for (FieldDef field : FIELDS) {
            if (sourceFields.contains(field.key())) {
                jdbcTemplate.update("UPDATE Song SET " + field.column() + " = (SELECT " + field.column()
                        + " FROM Song WHERE id = ?) WHERE id = ?", sourceId, destinationId);
            }
        }
        touch(destinationId);

        // 2. Lists: keep / drop the destination's, bring over / drop the source's
        mergeJoinList(LIST_TAGS, lists, "SongTag", "tag_id", destinationId, sourceId);
        mergeJoinList(LIST_FEATURED, lists, "SongFeaturedArtist", "artist_id", destinationId, sourceId);
        jdbcTemplate.update("""
                DELETE FROM SongFeaturedArtist
                WHERE song_id = ? AND artist_id = (SELECT artist_id FROM Song WHERE id = ?)
                """, destinationId, destinationId);
        mergeGallery(choice(lists, LIST_GALLERY), destinationId, sourceId);
        Set<Integer> linkChanged = mergeLinkedSongs(lists.get(LIST_LINKED), destinationId, sourceId);

        // 3. Plays and chart rows follow the destination
        int movedPlays = jdbcTemplate.update("UPDATE Play SET song_id = ? WHERE song_id = ?", destinationId, sourceId);
        int movedChartRows = 0;
        for (String table : SONG_REFERENCE_TABLES) {
            movedChartRows += jdbcTemplate.update("UPDATE " + table + " SET song_id = ? WHERE song_id = ?", destinationId, sourceId);
        }
        if (tableExists("playlist_shortcuts_queue")) {
            jdbcTemplate.update("UPDATE playlist_shortcuts_queue SET song_id = ? WHERE song_id = ?", destinationId, sourceId);
        }

        // 4. The source goes away (SQLite foreign keys are not enforced, so clean every child table by hand)
        jdbcTemplate.update("DELETE FROM SongTag WHERE song_id = ?", sourceId);
        jdbcTemplate.update("DELETE FROM SongFeaturedArtist WHERE song_id = ?", sourceId);
        jdbcTemplate.update("DELETE FROM SongImage WHERE song_id = ?", sourceId);
        jdbcTemplate.update("DELETE FROM Song WHERE id = ?", sourceId);

        // 5. Flag the weekly charts whose stored ranking no longer matches the plays, and the seasonal / yearly
        //    charts that no longer line up with theirs (app-wide banners)
        int staleChartWeeks = chartService.flagStaleWeeklyCharts(chartWeeks);
        int periodChartsToReview = chartService.flagMisalignedPeriodCharts(periodCharts);

        return new MergeResult(movedPlays, movedChartRows, linkChanged, staleChartWeeks, periodChartsToReview);
    }

    // ---------------------------------------------------------------------------------------------
    // Lists

    private static ListChoice choice(Map<String, ListChoice> lists, String key) {
        ListChoice choice = lists.get(key);
        return choice != null ? choice : new ListChoice(true, true);
    }

    private void mergeJoinList(String key, Map<String, ListChoice> lists, String table, String column,
                               int destinationId, int sourceId) {
        ListChoice choice = choice(lists, key);
        if (!choice.destination()) {
            jdbcTemplate.update("DELETE FROM " + table + " WHERE song_id = ?", destinationId);
        }
        if (choice.source()) {
            jdbcTemplate.update("INSERT INTO " + table + " (song_id, " + column + ") "
                    + "SELECT ?, " + column + " FROM " + table + " WHERE song_id = ? "
                    + "AND " + column + " NOT IN (SELECT " + column + " FROM " + table + " WHERE song_id = ?)",
                    destinationId, sourceId, destinationId);
        }
    }

    private void mergeGallery(ListChoice choice, int destinationId, int sourceId) {
        if (!choice.destination()) {
            jdbcTemplate.update("DELETE FROM SongImage WHERE song_id = ?", destinationId);
        }
        if (choice.source()) {
            Integer maxOrder = jdbcTemplate.queryForObject(
                    "SELECT COALESCE(MAX(display_order), 0) FROM SongImage WHERE song_id = ?", Integer.class, destinationId);
            jdbcTemplate.update("UPDATE SongImage SET song_id = ?, display_order = COALESCE(display_order, 0) + ? WHERE song_id = ?",
                    destinationId, maxOrder != null ? maxOrder : 0, sourceId);
        }
    }

    /** Returns the songs whose link group changed (empty when nothing changed). */
    private Set<Integer> mergeLinkedSongs(ListChoice requested, int destinationId, int sourceId) {
        List<Integer> destLinks = linkedIds(destinationId, destinationId, sourceId);
        List<Integer> srcLinks = linkedIds(sourceId, destinationId, sourceId);
        boolean sourceWasLinked = songLinkService.getLinkedSongIds(sourceId).size() > 1;
        ListChoice choice = requested != null ? requested : new ListChoice(true, true);

        Set<Integer> desired = new LinkedHashSet<>();
        if (choice.destination()) desired.addAll(destLinks);
        if (choice.source()) desired.addAll(srcLinks);

        Set<Integer> changed = new LinkedHashSet<>();
        if (sourceWasLinked) {
            changed.addAll(songLinkService.getLinkedSongIds(sourceId));
            songLinkService.removeSong(sourceId);
        }
        if (!desired.equals(new LinkedHashSet<>(destLinks))) {
            changed.addAll(songLinkService.saveLinkedSongs(destinationId, new ArrayList<>(desired)));
        }
        changed.remove(sourceId);
        return changed;
    }

    private void addList(List<ListOption> lists, String key, String label, List<ListItem> dest, List<ListItem> src) {
        if (dest.isEmpty() && src.isEmpty()) {
            return;
        }
        Set<Integer> destIds = new LinkedHashSet<>(dest.stream().map(ListItem::id).toList());
        Set<Integer> srcIds = new LinkedHashSet<>(src.stream().map(ListItem::id).toList());
        boolean same = !LIST_GALLERY.equals(key) && destIds.equals(srcIds);
        lists.add(new ListOption(key, label, dest, src, same));
    }

    private List<ListItem> tags(int songId) {
        return jdbcTemplate.query("""
                SELECT t.id, t.name FROM SongTag st JOIN Tag t ON t.id = st.tag_id
                WHERE st.song_id = ? ORDER BY LOWER(t.name)
                """, (rs, i) -> new ListItem(rs.getInt("id"), rs.getString("name"), null), songId);
    }

    private List<ListItem> featuredArtists(int songId) {
        return jdbcTemplate.query("""
                SELECT a.id, a.name FROM SongFeaturedArtist sfa JOIN Artist a ON a.id = sfa.artist_id
                WHERE sfa.song_id = ? ORDER BY LOWER(a.name)
                """, (rs, i) -> new ListItem(rs.getInt("id"), rs.getString("name"), null), songId);
    }

    private List<ListItem> gallery(int songId) {
        return jdbcTemplate.query("SELECT id FROM SongImage WHERE song_id = ? ORDER BY display_order, id",
                (rs, i) -> new ListItem(rs.getInt("id"), "Image " + (i + 1),
                        "/songs/" + songId + "/images/" + rs.getInt("id")), songId);
    }

    private List<Integer> linkedIds(int songId, int destinationId, int sourceId) {
        return songLinkService.getLinkedSongIds(songId).stream()
                .filter(id -> id != destinationId && id != sourceId)
                .toList();
    }

    private List<ListItem> linkedSongs(int songId, int destinationId, int sourceId) {
        List<ListItem> items = new ArrayList<>();
        for (Integer id : linkedIds(songId, destinationId, sourceId)) {
            items.addAll(jdbcTemplate.query("""
                    SELECT s.name, a.name AS artist_name FROM Song s JOIN Artist a ON a.id = s.artist_id WHERE s.id = ?
                    """, (rs, i) -> new ListItem(id, rs.getString("name") + " - " + rs.getString("artist_name"), null), id));
        }
        return items;
    }

    // ---------------------------------------------------------------------------------------------
    // Helpers

    private static void validatePair(int destinationId, int sourceId) {
        if (destinationId == sourceId) {
            throw new IllegalArgumentException("A song cannot be merged into itself");
        }
    }

    private Map<String, Object> loadSong(int songId) {
        try {
            return jdbcTemplate.queryForMap("SELECT * FROM Song WHERE id = ?", songId);
        } catch (EmptyResultDataAccessException e) {
            throw new IllegalArgumentException("Song " + songId + " no longer exists");
        }
    }

    private SongSummary summary(int songId, Map<String, Object> row) {
        Integer plays = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM Play WHERE song_id = ?", Integer.class, songId);
        Object albumId = row.get("album_id");
        String songImage = "/songs/" + songId + "/image?thumbnail=true";
        return new SongSummary(songId, (String) row.get("name"),
                lookupName("Artist", row.get("artist_id")), lookupName("Album", albumId),
                plays != null ? plays : 0,
                albumId != null ? "/albums/" + albumId + "/image?thumbnail=true" : songImage,
                albumId != null ? songImage : null);
    }

    private int countChartRows(int songId) {
        int total = 0;
        for (String table : SONG_REFERENCE_TABLES) {
            Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM " + table + " WHERE song_id = ?", Integer.class, songId);
            total += count != null ? count : 0;
        }
        return total;
    }

    private String display(FieldDef field, Object value) {
        if (value == null) {
            return null;
        }
        return switch (field.kind()) {
            case ARTIST -> lookupName("Artist", value);
            case ALBUM -> lookupName("Album", value);
            case LOOKUP -> lookupName(field.lookupTable(), value);
            case FLAG -> toInt(value) != 0 ? "Yes" : "No";
            case LENGTH -> {
                int seconds = toInt(value);
                yield (seconds / 60) + ":" + String.format("%02d", seconds % 60);
            }
            case DATE -> formatDate(String.valueOf(value));
            default -> String.valueOf(value);
        };
    }

    /** Flags default to 0, so NULL and 0 are the same value. */
    private static Integer flag(Object value) {
        return value == null ? 0 : toInt(value);
    }

    private static Object normalize(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        return value;
    }

    private static int toInt(Object value) {
        return value instanceof Number number ? number.intValue() : Integer.parseInt(String.valueOf(value));
    }

    static String formatDate(String raw) {
        if (raw.length() >= 10 && raw.charAt(4) == '-' && raw.charAt(7) == '-') {
            return raw.substring(8, 10) + "/" + raw.substring(5, 7) + "/" + raw.substring(0, 4);
        }
        return raw;
    }

    private String lookupName(String table, Object id) {
        if (id == null) {
            return null;
        }
        List<String> names = jdbcTemplate.queryForList("SELECT name FROM " + table + " WHERE id = ?", String.class, id);
        return names.isEmpty() ? "#" + id : names.get(0);
    }

    private void touch(int songId) {
        if (columnExists("Song", "update_date")) {
            jdbcTemplate.update("UPDATE Song SET update_date = CURRENT_TIMESTAMP WHERE id = ?", songId);
        }
    }

    private boolean tableExists(String table) {
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?", Integer.class, table);
        return count != null && count > 0;
    }

    private boolean columnExists(String table, String column) {
        return jdbcTemplate.queryForList("SELECT name FROM pragma_table_info(?)", String.class, table).contains(column);
    }
}
