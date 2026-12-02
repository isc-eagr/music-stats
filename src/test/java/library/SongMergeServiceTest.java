package library;

import library.repository.ChartEntryRepository;
import library.repository.ChartRepository;
import library.service.AppConfigService;
import library.service.ChartService;
import library.service.ItunesService;
import library.service.SongLinkService;
import library.service.SongMergeService;
import library.service.SongMergeService.ListChoice;
import library.service.SongMergeService.MergePreview;
import library.service.SongMergeService.MergeRequest;
import library.service.SongMergeService.MergeResult;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

class SongMergeServiceTest {

    // Seed: song 1 'Bidi Bidi Bom Bom' (tag Favorite, cover, 3 plays, charts) and
    // song 2 'No Me Queda Mas' (featured Guest Singer, one gallery image, 1 play), both Selena / Amor Prohibido.
    private static final int DEST = 2;
    private static final int SOURCE = 1;

    private TestDatabaseSupport db;
    private SongLinkService songLinkService;
    private ChartService chartService;
    private SongMergeService service;

    @BeforeEach
    void setUp() {
        db = TestDatabaseSupport.create();
        songLinkService = new SongLinkService(db.jdbcTemplate);
        songLinkService.initialize();
        chartService = new ChartService(mock(ChartRepository.class), mock(ChartEntryRepository.class), db.jdbcTemplate,
                mock(ItunesService.class), mock(AppConfigService.class), songLinkService);
        service = new SongMergeService(db.jdbcTemplate, songLinkService, chartService);
    }

    @AfterEach
    void tearDown() {
        db.close();
    }

    @Test
    void mergeMovesPlaysAndChartRowsThenDeletesSource() {
        MergeResult result = service.merge(DEST, new MergeRequest(SOURCE, Set.of("name"), null));

        assertEquals(3, result.movedPlays());
        assertEquals(17, result.movedChartRows());
        assertEquals(0, count("SELECT COUNT(*) FROM Song WHERE id = 1"));
        assertEquals(0, count("SELECT COUNT(*) FROM Play WHERE song_id = 1"));
        assertEquals(4, count("SELECT COUNT(*) FROM Play WHERE song_id = 2"));
        assertEquals(3, count("SELECT COUNT(*) FROM ChartEntry WHERE song_id = 2"));
        assertEquals(10, count("SELECT COUNT(*) FROM billboard_hot100_entry WHERE song_id = 2"));
        assertEquals(1, count("SELECT COUNT(*) FROM billboard_hot100_debut WHERE song_id = 2"));
        assertEquals(1, count("SELECT COUNT(*) FROM trl_debut WHERE song_id = 2"));
        assertEquals(2, count("SELECT COUNT(*) FROM vatos_cuntdown_entry WHERE song_id = 2"));

        // Picked field copied, everything else kept
        assertEquals("Bidi Bidi Bom Bom", db.jdbcTemplate.queryForObject("SELECT name FROM Song WHERE id = 2", String.class));
        assertEquals(3, count("SELECT override_genre_id FROM Song WHERE id = 2"));
        // Lists default to keeping both sides
        assertEquals(List.of(10), ids("SELECT tag_id FROM SongTag WHERE song_id = 2"));
        assertEquals(List.of(4), ids("SELECT artist_id FROM SongFeaturedArtist WHERE song_id = 2"));
        assertEquals(0, count("SELECT COUNT(*) FROM SongTag WHERE song_id = 1"));
    }

    @Test
    void mergeCopiesCoverAndDropsUnpickedListSides() {
        service.merge(DEST, new MergeRequest(SOURCE, Set.of("cover", "trackNumber"), Map.of(
                SongMergeService.LIST_TAGS, new ListChoice(false, false),
                SongMergeService.LIST_FEATURED, new ListChoice(false, true))));

        byte[] cover = db.jdbcTemplate.queryForObject("SELECT single_cover FROM Song WHERE id = 2", byte[].class);
        assertArrayEquals(new byte[]{3}, cover);
        assertEquals(1, count("SELECT track_number FROM Song WHERE id = 2"));
        assertEquals(0, count("SELECT COUNT(*) FROM SongTag WHERE song_id = 2"));
        assertEquals(0, count("SELECT COUNT(*) FROM SongFeaturedArtist WHERE song_id = 2"));
    }

    @Test
    void mergeMovesSourceGalleryAfterDestinationImagesOrDropsThem() {
        db.jdbcTemplate.update("INSERT INTO SongImage (id, song_id, image, display_order) VALUES (2, 1, X'07', 1)");

        service.merge(DEST, new MergeRequest(SOURCE, Set.of(), Map.of(
                SongMergeService.LIST_GALLERY, new ListChoice(true, true))));

        assertEquals(List.of(1, 2), ids("SELECT id FROM SongImage WHERE song_id = 2 ORDER BY display_order"));
        assertEquals(2, count("SELECT display_order FROM SongImage WHERE id = 2"));
    }

    @Test
    void mergeKeepsOnlySourceGalleryWhenDestinationSideIsDropped() {
        db.jdbcTemplate.update("INSERT INTO SongImage (id, song_id, image, display_order) VALUES (2, 1, X'07', 1)");

        service.merge(DEST, new MergeRequest(SOURCE, Set.of(), Map.of(
                SongMergeService.LIST_GALLERY, new ListChoice(false, true))));

        assertEquals(List.of(2), ids("SELECT id FROM SongImage WHERE song_id = 2"));
        assertEquals(0, count("SELECT COUNT(*) FROM SongImage WHERE id = 1"));
    }

    @Test
    void mergeCarriesSourceLinksOverAndRemovesSourceFromItsGroup() {
        songLinkService.saveLinkedSongs(SOURCE, List.of(3));

        MergeResult result = service.merge(DEST, new MergeRequest(SOURCE, Set.of(), null));

        assertEquals(List.of(2, 3), songLinkService.getLinkedSongIds(DEST));
        assertEquals(0, count("SELECT COUNT(*) FROM song_link_group_member WHERE song_id = 1"));
        assertTrue(result.linkChangedSongIds().containsAll(Set.of(2, 3)));
        assertFalse(result.linkChangedSongIds().contains(SOURCE));
    }

    @Test
    void mergeDissolvesSourceGroupWhenItsLinksAreNotKept() {
        songLinkService.saveLinkedSongs(SOURCE, List.of(3));

        service.merge(DEST, new MergeRequest(SOURCE, Set.of(),
                Map.of(SongMergeService.LIST_LINKED, new ListChoice(true, false))));

        assertEquals(List.of(DEST), songLinkService.getLinkedSongIds(DEST));
        assertEquals(0, count("SELECT COUNT(*) FROM song_link_group_member"));
        assertEquals(0, count("SELECT COUNT(*) FROM song_link_group"));
    }

    @Test
    void previewListsDifferencesListsAndCounts() {
        MergePreview preview = service.preview(DEST, SOURCE);

        assertEquals(1, preview.destination().playCount());
        assertEquals(3, preview.source().playCount());
        assertEquals(17, preview.sourceChartRows());

        Map<String, SongMergeService.FieldOption> fields = new java.util.HashMap<>();
        preview.fields().forEach(field -> fields.put(field.key(), field));
        assertFalse(fields.get("name").same());
        assertEquals("No Me Queda Mas", fields.get("name").destination());
        assertTrue(fields.get("artist").same());
        assertEquals("Selena", fields.get("artist").source());
        assertEquals("3:30", fields.get("length").source());
        assertEquals("Dance", fields.get("genre").destination());
        assertEquals(null, fields.get("genre").source()); // no override on the source: shown as Inherited
        assertEquals("/songs/1/image?thumbnail=true", fields.get("cover").sourceImageUrl());
        assertEquals(null, fields.get("cover").destinationImageUrl());
        assertFalse(fields.containsKey("releaseDate")); // empty on both, not shown

        Map<String, SongMergeService.ListOption> lists = new java.util.HashMap<>();
        preview.lists().forEach(list -> lists.put(list.key(), list));
        assertEquals("Favorite", lists.get("tags").source().get(0).label());
        assertTrue(lists.get("tags").destination().isEmpty());
        assertEquals("Guest Singer", lists.get("featured").destination().get(0).label());
        assertEquals("/songs/2/images/1", lists.get("gallery").destination().get(0).imageUrl());
        assertFalse(lists.containsKey("linked"));
    }

    @Test
    void mergeIntoItselfOrMissingSongIsRejected() {
        assertThrows(IllegalArgumentException.class, () -> service.preview(DEST, DEST));
        assertThrows(IllegalArgumentException.class, () -> service.merge(DEST, new MergeRequest(DEST, Set.of(), null)));
        assertThrows(IllegalArgumentException.class, () -> service.merge(DEST, new MergeRequest(999, Set.of(), null)));
        assertEquals(1, count("SELECT COUNT(*) FROM Song WHERE id = 2"));
    }

    @Test
    void mergeFlagsOnlyTheWeeklyChartsWhoseRankingChanged() {
        // Store 2024-W01 exactly as generation would rank it before the merge; drop the unrelated W02 entry
        db.jdbcTemplate.update("DELETE FROM ChartEntry WHERE chart_id IN (1, 2, 3)");
        db.jdbcTemplate.update("""
                INSERT INTO ChartEntry (chart_id, position, song_id, album_id, play_count)
                VALUES (1, 1, 1, NULL, 2), (1, 2, 3, NULL, 2), (1, 3, 2, NULL, 1),
                       (3, 1, NULL, 1, 3), (3, 2, NULL, 2, 2)
                """);

        MergeResult result = service.merge(DEST, new MergeRequest(SOURCE, Set.of(), null));

        // Song chart: 'No Me Queda Mas' now has 3 plays at #1. Album chart: same album, same counts
        assertEquals(1, result.staleChartWeeks());
        assertEquals(List.of("2024-W01"), chartService.getWeeksPendingRegeneration());
        assertEquals(List.of("song"), db.jdbcTemplate.queryForList(
                "SELECT chart_type FROM chart_regeneration_pending WHERE period_key = '2024-W01'", String.class));
    }

    @Test
    void mergeWithoutPlaysOrChartRowsFlagsNothing() {
        MergeResult result = service.merge(6, new MergeRequest(7, Set.of(), null));

        assertEquals(0, result.staleChartWeeks());
        assertTrue(chartService.getWeeksPendingRegeneration().isEmpty());
    }

    @Test
    void formatDateUsesDayMonthYear() {
        MergePreview preview = service.preview(5, 8);
        SongMergeService.FieldOption releaseDate = preview.fields().stream()
                .filter(field -> field.key().equals("releaseDate")).findFirst().orElseThrow();
        assertEquals("01/01/1995", releaseDate.destination());
        assertEquals("01/01/1975", releaseDate.source());
    }

    private int count(String sql) {
        Integer value = db.jdbcTemplate.queryForObject(sql, Integer.class);
        return value != null ? value : 0;
    }

    private List<Integer> ids(String sql) {
        return db.jdbcTemplate.queryForList(sql, Integer.class);
    }
}
