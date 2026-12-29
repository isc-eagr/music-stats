package library.entity;

import jakarta.persistence.*;
import java.sql.Date;
import java.sql.Timestamp;

@Entity
@Table(name = "Song")
public class Song {
    
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    @Column(name = "id")
    private Integer id;
    
    @Column(name = "artist_id", nullable = false)
    private Integer artistId;
    
    @Column(name = "album_id")
    private Integer albumId;
    
    @Column(name = "name", length = 500, nullable = false)
    private String name;
    
    @Column(name = "length_seconds")
    private Integer lengthSeconds;
    
    @Column(name = "is_single")
    private Boolean isSingle;
    
    @Column(name = "override_genre_id")
    private Integer overrideGenreId;
    
    @Column(name = "override_subgenre_id")
    private Integer overrideSubgenreId;
    
    @Column(name = "override_language_id")
    private Integer overrideLanguageId;
    
    @Column(name = "override_gender_id")
    private Integer overrideGenderId;
    
    @Column(name = "override_ethnicity_id")
    private Integer overrideEthnicityId;
    
    @Column(name = "release_date")
    private Date releaseDate;
    
    @Column(name = "organized")
    private Boolean organized;
    
    @Column(name = "track_number")
    private Integer trackNumber;
    
    /** When the song joined its album, only for songs added after the album came out. */
    @Column(name = "album_added_date")
    private Date albumAddedDate;
    
    @Lob
    @Basic(fetch = FetchType.LAZY)
    @Column(name = "single_cover")
    private byte[] singleCover;
    
    @Column(name = "creation_date")
    private Timestamp creationDate;
    
    @Column(name = "update_date")
    private Timestamp updateDate;
    
    // Transient fields for inherited values from Album and Artist
    @Transient
    private Integer albumGenreId;
    
    @Transient
    private Integer albumSubgenreId;
    
    @Transient
    private Integer albumLanguageId;
    
    @Transient
    private Integer artistGenreId;
    
    @Transient
    private Integer artistSubgenreId;
    
    @Transient
    private Integer artistLanguageId;
    
    @Transient
    private Integer artistGenderId;
    
    @Transient
    private Integer artistEthnicityId;
    
    // Methods to get effective (resolved) values with inheritance
    @Transient
    public Integer getEffectiveGenreId() {
        if (overrideGenreId != null) return overrideGenreId;
        if (albumGenreId != null) return albumGenreId;
        return artistGenreId;
    }
    
    @Transient
    public Integer getEffectiveSubgenreId() {
        if (overrideSubgenreId != null) return overrideSubgenreId;
        if (albumSubgenreId != null) return albumSubgenreId;
        return artistSubgenreId;
    }
    
    @Transient
    public Integer getEffectiveLanguageId() {
        if (overrideLanguageId != null) return overrideLanguageId;
        if (albumLanguageId != null) return albumLanguageId;
        return artistLanguageId;
    }
    
    @Transient
    public Integer getEffectiveGenderId() {
        if (overrideGenderId != null) return overrideGenderId;
        return artistGenderId;
    }
    
    @Transient
    public Integer getEffectiveEthnicityId() {
        if (overrideEthnicityId != null) return overrideEthnicityId;
        return artistEthnicityId;
    }
    
    // Transient field for formatted song length (mm:ss)
    @Transient
    public String getLengthFormatted() {
        if (lengthSeconds == null || lengthSeconds == 0) return null;
        int minutes = lengthSeconds / 60;
        int seconds = lengthSeconds % 60;
        return String.format("%d:%02d", minutes, seconds);
    }
    
    // Transient field for formatted date display
    @Transient
    public String getReleaseDateFormatted() {
        return formatDate(releaseDate, "dd-MMM-yyyy");
    }
    
    // Transient field for input field (dd/MM/yyyy format)
    @Transient
    public String getReleaseDateInput() {
        return formatDate(releaseDate, "dd/MM/yyyy");
    }
    
    @Transient
    public String getAlbumAddedDateFormatted() {
        return formatDate(albumAddedDate, "dd-MMM-yyyy");
    }
    
    @Transient
    public String getAlbumAddedDateInput() {
        return formatDate(albumAddedDate, "dd/MM/yyyy");
    }
    
    private static String formatDate(Date date, String pattern) {
        return date == null ? null : new java.text.SimpleDateFormat(pattern).format(date);
    }
    
    @Transient
    private Boolean inItunes;

    // Getters and Setters
    public Integer getId() {
        return id;
    }

    public void setId(Integer id) {
        this.id = id;
    }

    public Integer getArtistId() {
        return artistId;
    }

    public void setArtistId(Integer artistId) {
        this.artistId = artistId;
    }

    public Integer getAlbumId() {
        return albumId;
    }

    public void setAlbumId(Integer albumId) {
        this.albumId = albumId;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public Integer getLengthSeconds() {
        return lengthSeconds;
    }

    public void setLengthSeconds(Integer lengthSeconds) {
        this.lengthSeconds = lengthSeconds;
    }

    public Boolean getIsSingle() {
        return isSingle;
    }

    public void setIsSingle(Boolean isSingle) {
        this.isSingle = isSingle;
    }

    public Integer getOverrideGenreId() {
        return overrideGenreId;
    }

    public void setOverrideGenreId(Integer overrideGenreId) {
        this.overrideGenreId = overrideGenreId;
    }

    public Integer getOverrideSubgenreId() {
        return overrideSubgenreId;
    }

    public void setOverrideSubgenreId(Integer overrideSubgenreId) {
        this.overrideSubgenreId = overrideSubgenreId;
    }

    public Integer getOverrideLanguageId() {
        return overrideLanguageId;
    }

    public void setOverrideLanguageId(Integer overrideLanguageId) {
        this.overrideLanguageId = overrideLanguageId;
    }

    public Integer getOverrideGenderId() {
        return overrideGenderId;
    }

    public void setOverrideGenderId(Integer overrideGenderId) {
        this.overrideGenderId = overrideGenderId;
    }

    public Integer getOverrideEthnicityId() {
        return overrideEthnicityId;
    }

    public void setOverrideEthnicityId(Integer overrideEthnicityId) {
        this.overrideEthnicityId = overrideEthnicityId;
    }

    public Date getAlbumAddedDate() {
        return albumAddedDate;
    }
    
    public void setAlbumAddedDate(Date albumAddedDate) {
        this.albumAddedDate = albumAddedDate;
    }
    
    public Date getReleaseDate() {
        return releaseDate;
    }

    public void setReleaseDate(Date releaseDate) {
        this.releaseDate = releaseDate;
    }

    public byte[] getSingleCover() {
        return singleCover;
    }

    public void setSingleCover(byte[] singleCover) {
        this.singleCover = singleCover;
    }

    public Timestamp getCreationDate() {
        return creationDate;
    }

    public void setCreationDate(Timestamp creationDate) {
        this.creationDate = creationDate;
    }

    public Timestamp getUpdateDate() {
        return updateDate;
    }

    public void setUpdateDate(Timestamp updateDate) {
        this.updateDate = updateDate;
    }
    
    // Getters and setters for transient inherited fields
    public Integer getAlbumGenreId() {
        return albumGenreId;
    }
    
    public void setAlbumGenreId(Integer albumGenreId) {
        this.albumGenreId = albumGenreId;
    }
    
    public Integer getAlbumSubgenreId() {
        return albumSubgenreId;
    }
    
    public void setAlbumSubgenreId(Integer albumSubgenreId) {
        this.albumSubgenreId = albumSubgenreId;
    }
    
    public Integer getAlbumLanguageId() {
        return albumLanguageId;
    }
    
    public void setAlbumLanguageId(Integer albumLanguageId) {
        this.albumLanguageId = albumLanguageId;
    }
    
    public Integer getArtistGenreId() {
        return artistGenreId;
    }
    
    public void setArtistGenreId(Integer artistGenreId) {
        this.artistGenreId = artistGenreId;
    }
    
    public Integer getArtistSubgenreId() {
        return artistSubgenreId;
    }
    
    public void setArtistSubgenreId(Integer artistSubgenreId) {
        this.artistSubgenreId = artistSubgenreId;
    }
    
    public Integer getArtistLanguageId() {
        return artistLanguageId;
    }
    
    public void setArtistLanguageId(Integer artistLanguageId) {
        this.artistLanguageId = artistLanguageId;
    }
    
    public Integer getArtistGenderId() {
        return artistGenderId;
    }
    
    public void setArtistGenderId(Integer artistGenderId) {
        this.artistGenderId = artistGenderId;
    }
    
    public Integer getArtistEthnicityId() {
        return artistEthnicityId;
    }
    
    public void setArtistEthnicityId(Integer artistEthnicityId) {
        this.artistEthnicityId = artistEthnicityId;
    }

    public Boolean getOrganized() {
        return organized;
    }

    public void setOrganized(Boolean organized) {
        this.organized = organized;
    }
    
    public Integer getTrackNumber() {
        return trackNumber;
    }

    public void setTrackNumber(Integer trackNumber) {
        this.trackNumber = trackNumber;
    }
    
    public Boolean getInItunes() {
        return inItunes;
    }
    
    public void setInItunes(Boolean inItunes) {
        this.inItunes = inItunes;
    }
}
