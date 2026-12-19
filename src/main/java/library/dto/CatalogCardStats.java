package library.dto;

import library.util.TimeFormatUtils;

/**
 * The stats every secondary catalog card shares (Genre, Subgenre, Language, Ethnicity, Country), so a filtered list
 * (library.service.CatalogSliceService) can recompute them the same way for each catalog.
 */
public interface CatalogCardStats {

    /** The catalog value this card stands for: the lookup id, or the name for countries. */
    String getCatalogKey();

    String getName();

    /** Parent genre for the "genre" sort of subgenres; null elsewhere. */
    default String getParentSortName() {
        return null;
    }

    Integer getPlayCount();
    void setPlayCount(Integer v);
    Integer getVatitoPlayCount();
    void setVatitoPlayCount(Integer v);
    Integer getRobertloverPlayCount();
    void setRobertloverPlayCount(Integer v);
    Long getTimeListened();
    void setTimeListened(Long v);
    void setTimeListenedFormatted(String v);

    Integer getArtistCount();
    void setArtistCount(Integer v);
    Integer getAlbumCount();
    void setAlbumCount(Integer v);
    Integer getSongCount();
    void setSongCount(Integer v);

    void setMaleCount(Integer v);
    void setFemaleCount(Integer v);
    void setOtherCount(Integer v);
    void setMaleArtistCount(Integer v);
    void setFemaleArtistCount(Integer v);
    void setOtherArtistCount(Integer v);
    void setMaleAlbumCount(Integer v);
    void setFemaleAlbumCount(Integer v);
    void setOtherAlbumCount(Integer v);
    void setMalePlayCount(Integer v);
    void setFemalePlayCount(Integer v);
    void setOtherPlayCount(Integer v);
    void setMaleTimeListened(Long v);
    void setFemaleTimeListened(Long v);
    void setOtherTimeListened(Long v);

    Double getMaleArtistPercentage();
    Double getMaleAlbumPercentage();
    Double getMaleSongPercentage();
    Double getMalePlayPercentage();
    Double getMaleTimePercentage();

    Integer getMaleArtistCount();
    Integer getMaleAlbumCount();
    /** Male songs. */
    Integer getMaleCount();
    Integer getMalePlayCount();
    Long getMaleTimeListened();

    /** Male time listened as "2d 5h", for the card sort value. */
    default String getMaleTimeListenedFormatted() {
        return TimeFormatUtils.formatTime(getMaleTimeListened() == null ? 0L : getMaleTimeListened());
    }

    void setTopArtistId(Integer v);
    void setTopArtistName(String v);
    void setTopArtistGenderId(Integer v);
    void setTopAlbumId(Integer v);
    void setTopAlbumName(String v);
    void setTopAlbumArtistName(String v);
    void setTopAlbumGenderId(Integer v);
    void setTopSongId(Integer v);
    void setTopSongName(String v);
    void setTopSongArtistName(String v);
    void setTopSongGenderId(Integer v);
}
