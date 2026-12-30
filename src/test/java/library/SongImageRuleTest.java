package library;

import library.dto.ArtistSongDTO;
import library.dto.SongCardDTO;
import library.repository.ArtistImageRepository;
import library.repository.ArtistRepository;
import library.repository.LookupRepository;
import library.service.ArtistService;
import library.service.ItunesService;
import library.service.SongLinkService;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/** Keeps every screen on the one song image rule ("Song images" in AGENTS.md, {@link library.util.CoverUrls}). */
class SongImageRuleTest {

    private static final Path RESOURCES = Path.of("src/main/resources");
    private static final Path JAVA = Path.of("src/main/java/library");
    /** The only screens that reveal the song's own image on hover. */
    private static final List<String> HOVER_SCREENS = List.of("songs/list.html", "songs/detail.html", "js/graphs.js");

    @Test
    void cardsAndRowsFollowEveryCaseOfTheRule() {
        assertCovers(true, 5, true, "/albums/5/image?thumbnail=true", "/songs/10/image?thumbnail=true");
        assertCovers(false, 5, true, "/albums/5/image?thumbnail=true", null);
        assertCovers(true, 5, false, "/songs/10/image?thumbnail=true", null);
        assertCovers(false, 5, false, null, null);
        assertCovers(true, null, false, "/songs/10/image?thumbnail=true", null);
        assertCovers(false, null, false, null, null);
    }

    @Test
    void combinedVersionsShowTheMainVersionsOwnCover() {
        try (TestDatabaseSupport db = TestDatabaseSupport.create()) {
            SongLinkService links = new SongLinkService(db.jdbcTemplate);
            links.saveLinkedSongs(1, List.of(2));
            int mainId = links.chooseMainSongId(List.of(1, 2));
            ArtistService artists = new ArtistService(mock(ArtistRepository.class), mock(ArtistImageRepository.class),
                    mock(LookupRepository.class), db.jdbcTemplate, mock(ItunesService.class), links);
            // Only the other version's album has art: its flag must not send the main version to an empty album image
            List<ArtistSongDTO> versions = List.of(
                    artistSong(mainId, 50, true, false), artistSong(mainId == 1 ? 2 : 1, 51, false, true));

            List<ArtistSongDTO> combined = artists.combineLinkedSongs(versions);

            assertThat(combined).hasSize(1);
            assertThat(combined.get(0).getCoverUrl()).isEqualTo("/songs/" + mainId + "/image?thumbnail=true");
        }
    }

    @Test
    void onlyTheSongPageAndTheSongsListKnowTheSongsOwnImage() throws IOException {
        // An <img> built from a song's /image or from the album id of a song skips part of the rule
        Pattern direct = Pattern.compile("src=[^>]*?(/songs/[^>]{0,60}/image|(song|play|p|linkedSong)\\.albumId[^>]{0,20}/image)");
        List<String> offenders = new ArrayList<>();
        for (Path file : pages()) {
            if (name(file).equals("songs/detail.html")) continue;
            Matcher matcher = direct.matcher(read(file));
            while (matcher.find()) offenders.add(name(file) + ": " + matcher.group());
        }
        assertThat(offenders).as("use coverUrl (CoverUrls.song) or /songs/{id}/cover").isEmpty();
    }

    @Test
    void theSongImageShowsOnHoverOnlyOnTheSongsListAndTheSongPage() throws IOException {
        for (Path file : pages()) {
            if (HOVER_SCREENS.contains(name(file))) continue;
            assertThat(read(file)).as(name(file)).doesNotContain("song-image-hover", "coverHoverUrl", "album-cover-default");
        }
        assertThat(read(RESOURCES.resolve("templates/songs/list.html"))).contains("song.coverHoverUrl");
        assertThat(read(RESOURCES.resolve("static/js/graphs.js"))).contains("song.coverHoverUrl");
    }

    @Test
    void imageChecksAreWrittenOnce() throws IOException {
        try (Stream<Path> files = Files.walk(JAVA)) {
            for (Path file : files.filter(f -> f.toString().endsWith(".java")).toList()) {
                String name = file.getFileName().toString();
                // ChartEntryRepository: a @Query annotation cannot call the helper
                if (name.equals("CoverUrls.java") || name.equals("ChartEntryRepository.java")) continue;
                assertThat(read(file)).as(name + ": use CoverUrls.songHasImageSql").doesNotContain("single_cover IS NOT NULL OR EXISTS");
            }
        }
    }

    @Test
    void imagesAreNeverMuted() throws IOException {
        Pattern rule = Pattern.compile("([^{}]+)\\{([^{}]*)\\}");
        Pattern image = Pattern.compile("(\\bimg|-cover|-cov|-thumb|-image|-photo|-portrait|-avatar)(:hover)?\\s*(,|$)");
        Pattern muted = Pattern.compile("(?<![-\\w])(opacity\\s*:\\s*0?\\.\\d|filter\\s*:[^;]*(grayscale|brightness|saturate|sepia|opacity|contrast))");
        List<Path> files = new ArrayList<>(pages());
        try (Stream<Path> css = Files.walk(RESOURCES.resolve("static/css"))) {
            css.filter(f -> f.toString().endsWith(".css")).forEach(files::add);
        }
        List<String> offenders = new ArrayList<>();
        for (Path file : files) {
            Matcher matcher = rule.matcher(read(file).replaceAll("(?s)/\\*.*?\\*/", ""));
            while (matcher.find()) {
                String selector = matcher.group(1).strip();
                if (image.matcher(selector).find() && muted.matcher(matcher.group(2)).find()) {
                    offenders.add(name(file) + ": " + selector);
                }
            }
        }
        assertThat(offenders).as("images always show at full strength").isEmpty();
    }

    private static void assertCovers(boolean songImage, Integer albumId, boolean albumImage, String cover, String hover) {
        SongCardDTO card = new SongCardDTO();
        card.setId(10);
        card.setAlbumId(albumId);
        card.setHasImage(songImage);
        card.setAlbumHasImage(albumImage);
        assertThat(card.getCoverUrl()).isEqualTo(cover);
        assertThat(card.getCoverHoverUrl()).isEqualTo(hover);
        assertThat(artistSong(10, albumId, songImage, albumImage).getCoverUrl()).isEqualTo(cover);
    }

    private static ArtistSongDTO artistSong(int id, Integer albumId, boolean songImage, boolean albumImage) {
        ArtistSongDTO song = new ArtistSongDTO();
        song.setId(id);
        song.setAlbumId(albumId);
        song.setHasImage(songImage);
        song.setAlbumHasImage(albumImage);
        return song;
    }

    private static List<Path> pages() throws IOException {
        try (Stream<Path> templates = Files.walk(RESOURCES.resolve("templates"));
             Stream<Path> scripts = Files.walk(RESOURCES.resolve("static/js"))) {
            return Stream.concat(templates.filter(f -> f.toString().endsWith(".html")),
                    scripts.filter(f -> f.toString().endsWith(".js"))).toList();
        }
    }

    /** "songs/list.html", "js/graphs.js". */
    private static String name(Path file) {
        return file.getParent().getFileName() + "/" + file.getFileName();
    }

    private static String read(Path file) throws IOException {
        return Files.readString(file, StandardCharsets.UTF_8);
    }
}
