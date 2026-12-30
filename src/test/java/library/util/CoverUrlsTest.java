package library.util;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class CoverUrlsTest {

    @Test
    void songCoverIsTheAlbumArtThenTheSongArtThenNothing() {
        assertThat(CoverUrls.song(10, true, 5, true)).isEqualTo("/albums/5/image?thumbnail=true");
        assertThat(CoverUrls.song(10, false, 5, true)).isEqualTo("/albums/5/image?thumbnail=true");
        assertThat(CoverUrls.song(10, true, 5, false)).isEqualTo("/songs/10/image?thumbnail=true");
        assertThat(CoverUrls.song(10, true, null, false)).isEqualTo("/songs/10/image?thumbnail=true");
        assertThat(CoverUrls.song(10, false, 5, false)).as("no art at all: the generic cover").isNull();
        assertThat(CoverUrls.song(null, false, null, false)).isNull();
    }

    @Test
    void songArtShowsOnHoverOnlyWhenTheAlbumArtIsTheCover() {
        assertThat(CoverUrls.songHover(10, true, 5, true)).isEqualTo("/songs/10/image?thumbnail=true");
        assertThat(CoverUrls.songHover(10, true, 5, false)).as("already the cover").isNull();
        assertThat(CoverUrls.songHover(10, true, null, false)).isNull();
        assertThat(CoverUrls.songHover(10, false, 5, true)).isNull();
    }

    @Test
    void songCoverUrlAppliesTheRuleOnTheServer() {
        assertThat(CoverUrls.songCover(10)).isEqualTo("/songs/10/cover?thumbnail=true");
    }

    @Test
    void imageChecksCountGalleryArt() {
        assertThat(CoverUrls.songHasImageSql("s")).contains("s.single_cover IS NOT NULL", "FROM SongImage");
        assertThat(CoverUrls.albumHasImageSql("al")).contains("al.image IS NOT NULL", "FROM AlbumImage");
    }
}
