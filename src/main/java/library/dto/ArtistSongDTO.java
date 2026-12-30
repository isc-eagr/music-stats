package library.dto;

import java.util.List;

public class ArtistSongDTO {
    private Integer id;
    private String name;
    private Integer albumId;
    private String albumName;
    private String releaseDate; // formatted date
    private Integer length; // in seconds
    private String lengthFormatted; // mm:ss format
    private Integer vatitoPlays;
    private Integer robertloverPlays;
    private Integer totalPlays;
    private String totalListeningTime; // formatted as dd:hh:mm:ss (smart display)
    private Integer totalListeningTimeSeconds; // raw seconds for sorting
    private String firstListenedDate; // formatted date
    private String lastListenedDate; // formatted date
    private String genre;
    private String subgenre;
    private String ethnicity;
    private String language;
    private String country;
    private boolean hasImage;
    private boolean albumHasImage;
    private boolean isSingle;
    private boolean featuredOn; // true if this is a featured song (artist is featured, not the main artist)
    private Integer primaryArtistId; // the main artist's ID when this is a featured song
    private String primaryArtistName; // the main artist's name when this is a featured song
    private boolean fromGroup; // true if this song is from a group the artist belongs to
    private Integer sourceArtistId; // the group artist's ID when this is a group song
    private String sourceArtistName; // the group artist's name when this is a group song
    private Boolean inItunes;
    private List<String> totalPlayBreakdownItems;
    
    public ArtistSongDTO() {}
    
    // Getters and setters
    public Integer getId() {
        return id;
    }
    
    public void setId(Integer id) {
        this.id = id;
    }
    
    public String getName() {
        return name;
    }
    
    public void setName(String name) {
        this.name = name;
    }
    
    public Integer getAlbumId() {
        return albumId;
    }
    
    public void setAlbumId(Integer albumId) {
        this.albumId = albumId;
    }
    
    public String getAlbumName() {
        return albumName;
    }
    
    public void setAlbumName(String albumName) {
        this.albumName = albumName;
    }
    
    public Integer getLength() {
        return length;
    }
    
    public void setLength(Integer length) {
        this.length = length;
        // Auto-format when setting length
        if (length != null && length > 0) {
            int minutes = length / 60;
            int seconds = length % 60;
            this.lengthFormatted = String.format("%d:%02d", minutes, seconds);
        } else {
            this.lengthFormatted = "-";
        }
    }
    
    public String getLengthFormatted() {
        return lengthFormatted;
    }
    
    public void setLengthFormatted(String lengthFormatted) {
        this.lengthFormatted = lengthFormatted;
    }
    
    public Integer getVatitoPlays() {
        return vatitoPlays;
    }
    
    public void setVatitoPlays(Integer vatitoPlays) {
        this.vatitoPlays = vatitoPlays;
    }
    
    public Integer getRobertloverPlays() {
        return robertloverPlays;
    }
    
    public void setRobertloverPlays(Integer robertloverPlays) {
        this.robertloverPlays = robertloverPlays;
    }
    
    public Integer getTotalPlays() {
        return totalPlays;
    }
    
    public void setTotalPlays(Integer totalPlays) {
        this.totalPlays = totalPlays;
    }
    
    public String getTotalListeningTime() {
        return totalListeningTime;
    }
    
    public void setTotalListeningTime(String totalListeningTime) {
        this.totalListeningTime = totalListeningTime;
    }
    
    public String getFirstListenedDate() {
        return firstListenedDate;
    }
    
    public void setFirstListenedDate(String firstListenedDate) {
        this.firstListenedDate = firstListenedDate;
    }
    
    public String getLastListenedDate() {
        return lastListenedDate;
    }
    
    public void setLastListenedDate(String lastListenedDate) {
        this.lastListenedDate = lastListenedDate;
    }
    
    public String getReleaseDate() {
        return releaseDate;
    }
    
    public void setReleaseDate(String releaseDate) {
        this.releaseDate = releaseDate;
    }
    
    public Integer getTotalListeningTimeSeconds() {
        return totalListeningTimeSeconds;
    }
    
    public void setTotalListeningTimeSeconds(Integer totalListeningTimeSeconds) {
        this.totalListeningTimeSeconds = totalListeningTimeSeconds;
    }
    
    public String getGenre() {
        return genre;
    }
    
    public void setGenre(String genre) {
        this.genre = genre;
    }
    
    public String getSubgenre() {
        return subgenre;
    }
    
    public void setSubgenre(String subgenre) {
        this.subgenre = subgenre;
    }
    
    public String getEthnicity() {
        return ethnicity;
    }
    
    public void setEthnicity(String ethnicity) {
        this.ethnicity = ethnicity;
    }
    
    public String getLanguage() {
        return language;
    }
    
    public void setLanguage(String language) {
        this.language = language;
    }
    
    public String getCountry() {
        return country;
    }
    
    public void setCountry(String country) {
        this.country = country;
    }
    
    public boolean isHasImage() {
        return hasImage;
    }
    
    public boolean getHasImage() {
        return hasImage;
    }
    
    public void setHasImage(boolean hasImage) {
        this.hasImage = hasImage;
    }
    
    public boolean isAlbumHasImage() {
        return albumHasImage;
    }
    
    public boolean getAlbumHasImage() {
        return albumHasImage;
    }
    
    public void setAlbumHasImage(boolean albumHasImage) {
        this.albumHasImage = albumHasImage;
    }

    /** The image to show ({@link library.util.CoverUrls}); null shows the generic cover. */
    public String getCoverUrl() {
        return library.util.CoverUrls.song(id, hasImage, albumId, albumHasImage);
    }
    
    // Helper method to calculate and format total listening time
    public void calculateTotalListeningTime() {
        if (length != null && totalPlays != null && length > 0 && totalPlays > 0) {
            long totalSeconds = (long) length * totalPlays;
            
            long days = totalSeconds / 86400;
            long hours = (totalSeconds % 86400) / 3600;
            long minutes = (totalSeconds % 3600) / 60;
            long seconds = totalSeconds % 60;
            
            // Smart formatting
            if (days > 0) {
                this.totalListeningTime = String.format("%dd:%02d:%02d:%02d", days, hours, minutes, seconds);
            } else if (hours > 0) {
                this.totalListeningTime = String.format("%d:%02d:%02d", hours, minutes, seconds);
            } else {
                this.totalListeningTime = String.format("%d:%02d", minutes, seconds);
            }
        } else {
            this.totalListeningTime = "-";
        }
    }
    
    public boolean getIsSingle() {
        return isSingle;
    }
    
    public void setIsSingle(boolean isSingle) {
        this.isSingle = isSingle;
    }
    
    public boolean isFeaturedOn() {
        return featuredOn;
    }
    
    public void setFeaturedOn(boolean featuredOn) {
        this.featuredOn = featuredOn;
    }
    
    public Integer getPrimaryArtistId() {
        return primaryArtistId;
    }
    
    public void setPrimaryArtistId(Integer primaryArtistId) {
        this.primaryArtistId = primaryArtistId;
    }
    
    public String getPrimaryArtistName() {
        return primaryArtistName;
    }
    
    public void setPrimaryArtistName(String primaryArtistName) {
        this.primaryArtistName = primaryArtistName;
    }
    
    public boolean isFromGroup() {
        return fromGroup;
    }
    
    public void setFromGroup(boolean fromGroup) {
        this.fromGroup = fromGroup;
    }
    
    public Integer getSourceArtistId() {
        return sourceArtistId;
    }
    
    public void setSourceArtistId(Integer sourceArtistId) {
        this.sourceArtistId = sourceArtistId;
    }
    
    public String getSourceArtistName() {
        return sourceArtistName;
    }
    
    public void setSourceArtistName(String sourceArtistName) {
        this.sourceArtistName = sourceArtistName;
    }

    public Boolean getInItunes() {
        return inItunes;
    }

    public void setInItunes(Boolean inItunes) {
        this.inItunes = inItunes;
    }

    public List<String> getTotalPlayBreakdownItems() {
        return totalPlayBreakdownItems;
    }

    public void setTotalPlayBreakdownItems(List<String> totalPlayBreakdownItems) {
        this.totalPlayBreakdownItems = totalPlayBreakdownItems;
    }
}
