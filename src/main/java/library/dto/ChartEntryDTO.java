package library.dto;

import java.util.List;

/**
 * DTO for displaying a chart entry with calculated statistics.
 * Used in the weekly charts table display.
 */
public class ChartEntryDTO {
    
    // Core data from ChartEntry
    private Integer position;
    private Integer songId;
    private Integer albumId;
    private String songName;
    private String artistName;
    private Integer artistId;
    private Integer playCount;
    private boolean hasImage;
    private boolean albumHasImage;
    private Integer genderId;  // For gender-based row coloring
    private String genreName;  // Effective genre name (with override chain)
    // Weekly chart breakdown tiles; filled by ChartService.applyBreakdownAttributes (override chain included)
    private String ethnicityName;
    private String languageName;
    private String countryName;

    // Calculated stats from comparing with previous charts
    private Integer lastWeekPosition;      // null = new entry, -1 = re-entry
    private Integer lastWeekPlayCount;
    private Integer peakPosition;
    private Integer timesAtPeak;
    private Integer weeksOnChart;
    private String playBreakdown;
    private List<String> playBreakdownItems;
    
    // Getters and setters
    public Integer getPosition() {
        return position;
    }
    
    public void setPosition(Integer position) {
        this.position = position;
    }
    
    public Integer getSongId() {
        return songId;
    }
    
    public void setSongId(Integer songId) {
        this.songId = songId;
    }
    
    public Integer getAlbumId() {
        return albumId;
    }
    
    public void setAlbumId(Integer albumId) {
        this.albumId = albumId;
    }
    
    public String getSongName() {
        return songName;
    }
    
    public void setSongName(String songName) {
        this.songName = songName;
    }
    
    // For album charts
    private String albumName;
    
    public String getAlbumName() {
        return albumName;
    }
    
    public void setAlbumName(String albumName) {
        this.albumName = albumName;
    }
    
    public String getArtistName() {
        return artistName;
    }
    
    public void setArtistName(String artistName) {
        this.artistName = artistName;
    }
    
    public Integer getArtistId() {
        return artistId;
    }
    
    public void setArtistId(Integer artistId) {
        this.artistId = artistId;
    }
    
    public Integer getPlayCount() {
        return playCount;
    }
    
    public void setPlayCount(Integer playCount) {
        this.playCount = playCount;
    }
    
    public boolean isHasImage() {
        return hasImage;
    }
    
    public void setHasImage(boolean hasImage) {
        this.hasImage = hasImage;
    }

    public boolean isAlbumHasImage() {
        return albumHasImage;
    }

    public void setAlbumHasImage(boolean albumHasImage) {
        this.albumHasImage = albumHasImage;
    }

    /** Song entries: album art, else the song's own art, else null (the page shows the generic cover). */
    public String getSongCoverUrl() {
        return library.util.CoverUrls.song(songId, hasImage, albumId, albumHasImage);
    }

    public Integer getGenderId() {
        return genderId;
    }
    
    public void setGenderId(Integer genderId) {
        this.genderId = genderId;
    }

    public String getGenreName() {
        return genreName;
    }

    public String getEthnicityName() {
        return ethnicityName;
    }

    public void setEthnicityName(String ethnicityName) {
        this.ethnicityName = ethnicityName;
    }

    public String getLanguageName() {
        return languageName;
    }

    public void setLanguageName(String languageName) {
        this.languageName = languageName;
    }

    public String getCountryName() {
        return countryName;
    }

    public void setCountryName(String countryName) {
        this.countryName = countryName;
    }

    public void setGenreName(String genreName) {
        this.genreName = genreName;
    }
    
    public Integer getLastWeekPosition() {
        return lastWeekPosition;
    }
    
    public void setLastWeekPosition(Integer lastWeekPosition) {
        this.lastWeekPosition = lastWeekPosition;
    }
    
    public Integer getLastWeekPlayCount() {
        return lastWeekPlayCount;
    }
    
    public void setLastWeekPlayCount(Integer lastWeekPlayCount) {
        this.lastWeekPlayCount = lastWeekPlayCount;
    }
    
    public Integer getPeakPosition() {
        return peakPosition;
    }
    
    public void setPeakPosition(Integer peakPosition) {
        this.peakPosition = peakPosition;
    }
    
    public Integer getTimesAtPeak() {
        return timesAtPeak;
    }
    
    public void setTimesAtPeak(Integer timesAtPeak) {
        this.timesAtPeak = timesAtPeak;
    }

    public Integer getWeeksAtPeak() {
        return timesAtPeak;
    }

    public void setWeeksAtPeak(Integer weeksAtPeak) {
        this.timesAtPeak = weeksAtPeak;
    }
    
    public Integer getWeeksOnChart() {
        return weeksOnChart;
    }
    
    public void setWeeksOnChart(Integer weeksOnChart) {
        this.weeksOnChart = weeksOnChart;
    }

    public String getPlayBreakdown() {
        return playBreakdown;
    }

    public void setPlayBreakdown(String playBreakdown) {
        this.playBreakdown = playBreakdown;
    }

    public List<String> getPlayBreakdownItems() {
        return playBreakdownItems;
    }

    public void setPlayBreakdownItems(List<String> playBreakdownItems) {
        this.playBreakdownItems = playBreakdownItems;
    }
    
    // Computed properties
    
    /**
     * Returns true if this is a new entry (first time on chart).
     */
    public boolean isNewEntry() {
        return lastWeekPosition == null && weeksOnChart != null && weeksOnChart == 1;
    }
    
    /**
     * Returns true if this is a re-entry (was on chart before, dropped off, now back).
     */
    public boolean isReEntry() {
        return lastWeekPosition != null && lastWeekPosition == -1;
    }
    
    /**
     * Returns the position change from last week.
     * Positive = moved up, Negative = moved down, 0 = same position.
     * Returns null if new entry or re-entry.
     */
    public Integer getPositionChange() {
        if (lastWeekPosition == null || lastWeekPosition < 0) {
            return null;
        }
        return lastWeekPosition - position; // Higher last week position = moved up
    }

    public String getMovementDisplay() {
        if (isNewEntry()) {
            return "NEW";
        }
        if (isReEntry()) {
            return "RE";
        }

        Integer change = getPositionChange();
        if (change == null) {
            return "-";
        }
        if (change > 0) {
            return "+" + change;
        }
        if (change < 0) {
            return String.valueOf(change);
        }
        return "=";
    }

    public String getMovementClass() {
        if (isNewEntry()) {
            return "mvmt-new";
        }
        if (isReEntry()) {
            return "mvmt-re";
        }

        Integer change = getPositionChange();
        if (change == null) {
            return "";
        }
        if (change > 0) {
            return "mvmt-up";
        }
        if (change < 0) {
            return "mvmt-down";
        }
        return "mvmt-same";
    }
}
