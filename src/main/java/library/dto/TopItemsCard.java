package library.dto;

/** A list card that shows its most played artist, album and song. */
public interface TopItemsCard {

    Integer getTopArtistId();
    void setTopArtistId(Integer v);
    void setTopArtistName(String v);
    void setTopArtistGenderId(Integer v);
    Integer getTopAlbumId();
    void setTopAlbumId(Integer v);
    void setTopAlbumName(String v);
    void setTopAlbumArtistName(String v);
    void setTopAlbumGenderId(Integer v);
    Integer getTopSongId();
    void setTopSongId(Integer v);
    void setTopSongName(String v);
    void setTopSongArtistName(String v);
    void setTopSongGenderId(Integer v);
}
