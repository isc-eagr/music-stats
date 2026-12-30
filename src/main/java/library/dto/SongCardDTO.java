package library.dto;

import java.util.List;

public class SongCardDTO {
    private Integer id;
    private String name;
    private String artistName;
    private Integer artistId;
    private String albumName;
    private Integer albumId;
    private Integer genreId;
    private String genreName;
    private Integer subgenreId;
    private String subgenreName;
    private Integer languageId;
    private String languageName;
    private Integer ethnicityId;
    private String ethnicityName;
    private Integer genderId;
    private String releaseDate;
    private String firstListenedDate;
    private String lastListenedDate;
    private Integer trackNumber;
    private Integer lengthSeconds;
    private String lengthFormatted;
    private Integer playCount;
    private Integer vatitoPlayCount;
    private Integer robertloverPlayCount;
    private Long timeListened; // in seconds
    private String timeListenedFormatted;
    private boolean hasImage;
    private boolean albumHasImage;
    private String genderName;
    private String country;
    private Boolean organized;
    private Boolean isSingle;
    private Boolean inItunes; // Whether song exists in iTunes library
    private String birthDate; // Artist birth date
    private String deathDate; // Artist death date
    private Integer imageCount; // Count of primary + gallery images
    private Integer billboardPeak; // Best position on Billboard Hot 100
    private Integer billboardWeeks; // Total weeks spent on Billboard Hot 100
    private Integer billboardWeeksAtPeak; // Weeks spent at Billboard peak position
    private Integer seasonalChartPeak; // Best position on seasonal chart
    private Integer trlDays; // Total days spent on TRL
    private Integer trlDaysAtPeak; // Days spent at TRL peak position
    private Integer trlPeak; // Best position on TRL
    private Integer vatosCuntdownDays; // Total days spent on Vato's Cuntdown
    private Integer vatosCuntdownDaysAtPeak; // Days spent at Vato's Cuntdown peak position
    private Integer vatosCuntdownPeak; // Best position on Vato's Cuntdown
    private Integer weeklyChartPeak; // Best position on weekly chart
    private Integer weeklyChartWeeks; // Total weeks spent on weekly chart
    private Integer yearlyChartPeak; // Best position on yearly chart
    private String weeklyChartPeakStartDate; // Start date of the week when weekly peak was first reached
    private String seasonalChartPeakPeriod; // Period key when seasonal peak was first reached
    private String yearlyChartPeakPeriod; // Period key when yearly peak was first reached
    private Integer weeklyChartPeakWeeks; // Number of weeks spent at the peak position
    private Integer seasonalChartPeakSeasons; // Number of seasons spent at the peak position
    private Integer yearlyChartPeakYears; // Number of years spent at the peak position
    private Integer daysListened;
    private Integer weeksListened;
    private Integer monthsListened;
    private Integer yearsListened;
    private Boolean linkedSongGroup;
    private Integer linkedSongCount;
    private List<String> totalPlayBreakdownItems;
    private List<String> primaryPlayBreakdownItems;
    private List<String> legacyPlayBreakdownItems;

    // Getters and Setters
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

    public String getAlbumName() {
        return albumName;
    }

    public void setAlbumName(String albumName) {
        this.albumName = albumName;
    }

    public Integer getAlbumId() {
        return albumId;
    }

    public void setAlbumId(Integer albumId) {
        this.albumId = albumId;
    }

    public String getGenreName() {
        return genreName;
    }

    public void setGenreName(String genreName) {
        this.genreName = genreName;
    }

    public Integer getGenreId() {
        return genreId;
    }

    public void setGenreId(Integer genreId) {
        this.genreId = genreId;
    }

    public String getSubgenreName() {
        return subgenreName;
    }

    public void setSubgenreName(String subgenreName) {
        this.subgenreName = subgenreName;
    }

    public Integer getSubgenreId() {
        return subgenreId;
    }

    public void setSubgenreId(Integer subgenreId) {
        this.subgenreId = subgenreId;
    }

    public String getLanguageName() {
        return languageName;
    }

    public void setLanguageName(String languageName) {
        this.languageName = languageName;
    }

    public Integer getLanguageId() {
        return languageId;
    }

    public void setLanguageId(Integer languageId) {
        this.languageId = languageId;
    }

    public Integer getEthnicityId() {
        return ethnicityId;
    }

    public void setEthnicityId(Integer ethnicityId) {
        this.ethnicityId = ethnicityId;
    }

    public String getEthnicityName() {
        return ethnicityName;
    }

    public void setEthnicityName(String ethnicityName) {
        this.ethnicityName = ethnicityName;
    }

    public Integer getGenderId() {
        return genderId;
    }

    public void setGenderId(Integer genderId) {
        this.genderId = genderId;
    }

    public String getReleaseDate() {
        return releaseDate;
    }

    public void setReleaseDate(String releaseDate) {
        this.releaseDate = releaseDate;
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

    public Integer getTrackNumber() {
        return trackNumber;
    }

    public void setTrackNumber(Integer trackNumber) {
        this.trackNumber = trackNumber;
    }

    public Integer getLengthSeconds() {
        return lengthSeconds;
    }

    public void setLengthSeconds(Integer lengthSeconds) {
        this.lengthSeconds = lengthSeconds;
    }

    public String getLengthFormatted() {
        return lengthFormatted;
    }

    public void setLengthFormatted(String lengthFormatted) {
        this.lengthFormatted = lengthFormatted;
    }

    public Integer getPlayCount() {
        return playCount;
    }

    public void setPlayCount(Integer playCount) {
        this.playCount = playCount;
    }

    public Integer getVatitoPlayCount() {
        return vatitoPlayCount;
    }

    public void setVatitoPlayCount(Integer vatitoPlayCount) {
        this.vatitoPlayCount = vatitoPlayCount;
    }

    public Integer getRobertloverPlayCount() {
        return robertloverPlayCount;
    }

    public void setRobertloverPlayCount(Integer robertloverPlayCount) {
        this.robertloverPlayCount = robertloverPlayCount;
    }

    public Long getTimeListened() {
        return timeListened;
    }

    public void setTimeListened(Long timeListened) {
        this.timeListened = timeListened;
    }

    public String getTimeListenedFormatted() {
        return timeListenedFormatted;
    }

    public void setTimeListenedFormatted(String timeListenedFormatted) {
        this.timeListenedFormatted = timeListenedFormatted;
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

    /** The song's own image, shown on hover when the album's is the cover; null otherwise. */
    public String getCoverHoverUrl() {
        return library.util.CoverUrls.songHover(id, hasImage, albumId, albumHasImage);
    }

    public String getGenderName() {
        return genderName;
    }

    public void setGenderName(String genderName) {
        this.genderName = genderName;
    }

    public String getCountry() {
        return country;
    }

    public void setCountry(String country) {
        this.country = country;
    }

    public Boolean getOrganized() {
        return organized;
    }

    public void setOrganized(Boolean organized) {
        this.organized = organized;
    }

    public Boolean getIsSingle() {
        return isSingle;
    }

    public void setIsSingle(Boolean isSingle) {
        this.isSingle = isSingle;
    }

    public Boolean getInItunes() {
        return inItunes;
    }

    public void setInItunes(Boolean inItunes) {
        this.inItunes = inItunes;
    }

    public String getBirthDate() {
        return birthDate;
    }

    public void setBirthDate(String birthDate) {
        this.birthDate = birthDate;
    }

    public String getDeathDate() {
        return deathDate;
    }

    public void setDeathDate(String deathDate) {
        this.deathDate = deathDate;
    }

    public Integer getImageCount() {
        return imageCount;
    }

    public void setImageCount(Integer imageCount) {
        this.imageCount = imageCount;
    }

    public Integer getDaysListened() {
        return daysListened;
    }

    public void setDaysListened(Integer daysListened) {
        this.daysListened = daysListened;
    }

    public Integer getWeeksListened() {
        return weeksListened;
    }

    public void setWeeksListened(Integer weeksListened) {
        this.weeksListened = weeksListened;
    }

    public Integer getMonthsListened() {
        return monthsListened;
    }

    public void setMonthsListened(Integer monthsListened) {
        this.monthsListened = monthsListened;
    }

    public Integer getYearsListened() {
        return yearsListened;
    }

    public void setYearsListened(Integer yearsListened) {
        this.yearsListened = yearsListened;
    }

    /** Not a bean getter, so the list APIs' JSON leaves it out; the More panel calls it directly. */
    public java.util.List<ConsistencyPeriodDTO> consistencyPeriods() {
        return ConsistencyPeriodDTO.forCard(daysListened, weeksListened, monthsListened, yearsListened, firstListenedDate);
    }

    public Boolean getLinkedSongGroup() {
        return linkedSongGroup;
    }

    public void setLinkedSongGroup(Boolean linkedSongGroup) {
        this.linkedSongGroup = linkedSongGroup;
    }

    public Integer getLinkedSongCount() {
        return linkedSongCount;
    }

    public void setLinkedSongCount(Integer linkedSongCount) {
        this.linkedSongCount = linkedSongCount;
    }

    public List<String> getTotalPlayBreakdownItems() {
        return totalPlayBreakdownItems;
    }

    public void setTotalPlayBreakdownItems(List<String> totalPlayBreakdownItems) {
        this.totalPlayBreakdownItems = totalPlayBreakdownItems;
    }

    public List<String> getPrimaryPlayBreakdownItems() {
        return primaryPlayBreakdownItems;
    }

    public void setPrimaryPlayBreakdownItems(List<String> primaryPlayBreakdownItems) {
        this.primaryPlayBreakdownItems = primaryPlayBreakdownItems;
    }

    public List<String> getLegacyPlayBreakdownItems() {
        return legacyPlayBreakdownItems;
    }

    public void setLegacyPlayBreakdownItems(List<String> legacyPlayBreakdownItems) {
        this.legacyPlayBreakdownItems = legacyPlayBreakdownItems;
    }

    public Integer getSeasonalChartPeak() {
        return seasonalChartPeak;
    }

    public void setSeasonalChartPeak(Integer seasonalChartPeak) {
        this.seasonalChartPeak = seasonalChartPeak;
    }

    public Integer getBillboardPeak() {
        return billboardPeak;
    }

    public void setBillboardPeak(Integer billboardPeak) {
        this.billboardPeak = billboardPeak;
    }

    public Integer getBillboardWeeks() {
        return billboardWeeks;
    }

    public void setBillboardWeeks(Integer billboardWeeks) {
        this.billboardWeeks = billboardWeeks;
    }

    public Integer getBillboardWeeksAtPeak() {
        return billboardWeeksAtPeak;
    }

    public void setBillboardWeeksAtPeak(Integer billboardWeeksAtPeak) {
        this.billboardWeeksAtPeak = billboardWeeksAtPeak;
    }

    public Integer getTrlDays() {
        return trlDays;
    }

    public void setTrlDays(Integer trlDays) {
        this.trlDays = trlDays;
    }

    public Integer getTrlDaysAtPeak() {
        return trlDaysAtPeak;
    }

    public void setTrlDaysAtPeak(Integer trlDaysAtPeak) {
        this.trlDaysAtPeak = trlDaysAtPeak;
    }

    public Integer getTrlPeak() {
        return trlPeak;
    }

    public void setTrlPeak(Integer trlPeak) {
        this.trlPeak = trlPeak;
    }

    public Integer getVatosCuntdownDays() {
        return vatosCuntdownDays;
    }

    public void setVatosCuntdownDays(Integer vatosCuntdownDays) {
        this.vatosCuntdownDays = vatosCuntdownDays;
    }

    public Integer getVatosCuntdownDaysAtPeak() {
        return vatosCuntdownDaysAtPeak;
    }

    public void setVatosCuntdownDaysAtPeak(Integer vatosCuntdownDaysAtPeak) {
        this.vatosCuntdownDaysAtPeak = vatosCuntdownDaysAtPeak;
    }

    public Integer getVatosCuntdownPeak() {
        return vatosCuntdownPeak;
    }

    public void setVatosCuntdownPeak(Integer vatosCuntdownPeak) {
        this.vatosCuntdownPeak = vatosCuntdownPeak;
    }

    public Integer getWeeklyChartPeak() {
        return weeklyChartPeak;
    }

    public void setWeeklyChartPeak(Integer weeklyChartPeak) {
        this.weeklyChartPeak = weeklyChartPeak;
    }

    public Integer getWeeklyChartWeeks() {
        return weeklyChartWeeks;
    }

    public void setWeeklyChartWeeks(Integer weeklyChartWeeks) {
        this.weeklyChartWeeks = weeklyChartWeeks;
    }

    public Integer getYearlyChartPeak() {
        return yearlyChartPeak;
    }

    public void setYearlyChartPeak(Integer yearlyChartPeak) {
        this.yearlyChartPeak = yearlyChartPeak;
    }

    public String getWeeklyChartPeakStartDate() {
        return weeklyChartPeakStartDate;
    }

    public void setWeeklyChartPeakStartDate(String weeklyChartPeakStartDate) {
        this.weeklyChartPeakStartDate = weeklyChartPeakStartDate;
    }

    public String getSeasonalChartPeakPeriod() {
        return seasonalChartPeakPeriod;
    }

    public void setSeasonalChartPeakPeriod(String seasonalChartPeakPeriod) {
        this.seasonalChartPeakPeriod = seasonalChartPeakPeriod;
    }

    public String getYearlyChartPeakPeriod() {
        return yearlyChartPeakPeriod;
    }

    public void setYearlyChartPeakPeriod(String yearlyChartPeakPeriod) {
        this.yearlyChartPeakPeriod = yearlyChartPeakPeriod;
    }

    private Integer ageAtRelease;
    private Integer featuredArtistCount;

    public Integer getAgeAtRelease() {
        return ageAtRelease;
    }

    public void setAgeAtRelease(Integer ageAtRelease) {
        this.ageAtRelease = ageAtRelease;
    }

    public Integer getFeaturedArtistCount() {
        return featuredArtistCount;
    }

    public void setFeaturedArtistCount(Integer featuredArtistCount) {
        this.featuredArtistCount = featuredArtistCount;
    }

    public Integer getWeeklyChartPeakWeeks() {
        return weeklyChartPeakWeeks;
    }

    public void setWeeklyChartPeakWeeks(Integer weeklyChartPeakWeeks) {
        this.weeklyChartPeakWeeks = weeklyChartPeakWeeks;
    }

    public Integer getSeasonalChartPeakSeasons() {
        return seasonalChartPeakSeasons;
    }

    public void setSeasonalChartPeakSeasons(Integer seasonalChartPeakSeasons) {
        this.seasonalChartPeakSeasons = seasonalChartPeakSeasons;
    }

    public Integer getYearlyChartPeakYears() {
        return yearlyChartPeakYears;
    }

    public void setYearlyChartPeakYears(Integer yearlyChartPeakYears) {
        this.yearlyChartPeakYears = yearlyChartPeakYears;
    }
}
