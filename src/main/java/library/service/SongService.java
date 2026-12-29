package library.service;

import library.dto.FeaturedArtistDTO;
import library.dto.CatalogBreakdownCounts;
import library.dto.PlayDTO;
import library.dto.SongCardDTO;
import library.dto.SongStatsQuery;
import library.dto.SongStatsRow;
import library.entity.Song;
import library.entity.SongImage;
import library.repository.LookupRepository;
import library.repository.SongImageRepository;
import library.repository.SongRepository;
import library.repository.SongRepository.VersionPlays;
import library.repository.SongRepository.VersionView;
import library.util.DateFormatUtils;
import library.util.SongVersions;
import library.util.TimeFormatUtils;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.ToIntFunction;
import java.util.stream.Collectors;

@Service
public class SongService {

    
    private final SongRepository songRepository;
    private final SongImageRepository songImageRepository;
    private final LookupRepository lookupRepository;
    private final JdbcTemplate jdbcTemplate;
    private final ItunesService itunesService;
    private final AppConfigService appConfigService;
    private final SongLinkService songLinkService;
    
    public SongService(SongRepository songRepository, SongImageRepository songImageRepository, LookupRepository lookupRepository, JdbcTemplate jdbcTemplate,
                       ItunesService itunesService, AppConfigService appConfigService, SongLinkService songLinkService) {
        this.songRepository = songRepository;
        this.songImageRepository = songImageRepository;
        this.lookupRepository = lookupRepository;
        this.jdbcTemplate = jdbcTemplate;
        this.itunesService = itunesService;
        this.appConfigService = appConfigService;
        this.songLinkService = songLinkService;
    }

    public String getItunesSongIdsJson(String inItunes) {
        if (inItunes == null || inItunes.isEmpty()) return null;
        return itunesService.getAllItunesSongIdsJson();
    }

    private record SongPresenceRequest(Integer id, String artistName, String albumName, String songName)
            implements ItunesService.SongPresenceLookup {
    }

    private void populateSongItunesPresence(List<SongCardDTO> songs) {
        if (songs == null || songs.isEmpty()) {
            return;
        }

        List<SongPresenceRequest> presenceRequests = songs.stream()
                .map(song -> new SongPresenceRequest(song.getId(), song.getArtistName(), song.getAlbumName(), song.getName()))
                .toList();
        Map<Integer, Boolean> presenceById = itunesService.getSongPresenceById(presenceRequests);

        for (SongCardDTO song : songs) {
            song.setInItunes(Boolean.TRUE.equals(presenceById.get(song.getId())));
        }
    }
    
    public List<SongCardDTO> getSongs(String name, List<Integer> artistName, List<Integer> featuredArtistIds, String albumName,
                                       List<Integer> genreIds, String genreMode,
                                       List<Integer> subgenreIds, String subgenreMode,
                                       List<Integer> languageIds, String languageMode,
                                       List<Integer> genderIds, String genderMode,
                                       List<Integer> ethnicityIds, String ethnicityMode,
                                       List<String> countries, String countryMode,
                                       List<Integer> tagIds, String tagMode,
                                       List<String> accounts, String accountMode,
                                       String releaseDate, String releaseDateFrom, String releaseDateTo, String releaseDateMode,
                                       String firstListenedDate, String firstListenedDateFrom, String firstListenedDateTo, String firstListenedDateMode,
                                       String lastListenedDate, String lastListenedDateFrom, String lastListenedDateTo, String lastListenedDateMode,
                                       String listenedDateFrom, String listenedDateTo,
                                       String organized, Integer imageCountMin, Integer imageCountMax, String hasFeaturedArtists, String isBand, String isSingle,
                                       Integer ageMin, Integer ageMax,
                                       Integer ageAtReleaseMin, Integer ageAtReleaseMax,
                                       String birthDate, String birthDateFrom, String birthDateTo, String birthDateMode,
                                       String deathDate, String deathDateFrom, String deathDateTo, String deathDateMode,
                                       String itunesIdsJson, String inItunes,
                                       Integer playCountMin, Integer playCountMax,
                                       Integer trackNumber, String trackNumberMode,
                                       Integer lengthMin, Integer lengthMax, String lengthMode,
                                       Integer weeklyChartPeak, String weeklyChartPeakMode, Integer weeklyChartWeeks,
                                       Integer weeklyChartPeakWeeks, String weeklyChartPeakWeeksMode,
                                       String weeklyChartDateFrom, String weeklyChartDateTo, String weeklyChartSeason,
                                       Integer trlPeak, String trlPeakMode, Integer trlDays,
                                       Integer trlDaysAtPeak, String trlDaysAtPeakMode,
                                       String trlDateFrom, String trlDateTo,
                                       Integer vatosCuntdownPeak, String vatosCuntdownPeakMode, Integer vatosCuntdownDays,
                                       Integer vatosCuntdownDaysAtPeak, String vatosCuntdownDaysAtPeakMode,
                                       String vatosCuntdownDateFrom, String vatosCuntdownDateTo,
                                       Integer billboardPeak, String billboardPeakMode, Integer billboardWeeks,
                                       Integer billboardWeeksAtPeak, String billboardWeeksAtPeakMode,
                                       String billboardDateFrom, String billboardDateTo,
                                       Integer seasonalChartPeak, Integer seasonalChartSeasons,
                                       String seasonalChartDateFrom, String seasonalChartDateTo, String seasonalChartSeason,
                                       Integer yearlyChartPeak, Integer yearlyChartYears,
                                       String yearlyChartDateFrom, String yearlyChartDateTo,
                                       String sortBy, String sortDirection,
                                       String sortBy2, String sortDirection2,
                                       String sortBy3, String sortDirection3,
                                       Integer randomSeed,
                                       int page, int perPage,
                                       boolean includeExtendedStats) {
        // Normalize empty lists to null to avoid native SQL IN () syntax errors in SQLite
        if (accounts != null && accounts.isEmpty()) accounts = null;
        if (tagIds != null && tagIds.isEmpty()) tagIds = null;
        
        boolean includeExpensiveStats = includeExtendedStats || requiresExpensiveStatsForSort(sortBy, sortBy2, sortBy3);

        SongStatsQuery query = new SongStatsQuery(
                name, artistName, featuredArtistIds, albumName, genreIds, genreMode,
                subgenreIds, subgenreMode, languageIds, languageMode, genderIds, genderMode,
                ethnicityIds, ethnicityMode, countries, countryMode, tagIds, tagMode, accounts, accountMode,
                releaseDate, releaseDateFrom, releaseDateTo, releaseDateMode,
                firstListenedDate, firstListenedDateFrom, firstListenedDateTo, firstListenedDateMode,
                lastListenedDate, lastListenedDateFrom, lastListenedDateTo, lastListenedDateMode,
                listenedDateFrom, listenedDateTo,
                organized, imageCountMin, imageCountMax, hasFeaturedArtists, isBand, isSingle,
                itunesIdsJson, inItunes,
                ageMin, ageMax,
                ageAtReleaseMin, ageAtReleaseMax,
                birthDate, birthDateFrom, birthDateTo, birthDateMode,
                deathDate, deathDateFrom, deathDateTo, deathDateMode,
                playCountMin, playCountMax,
                trackNumber, trackNumberMode,
                lengthMin, lengthMax, lengthMode,
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartPeakWeeks, weeklyChartPeakWeeksMode,
                weeklyChartDateFrom, weeklyChartDateTo, weeklyChartSeason,
                trlPeak, trlPeakMode, trlDays, trlDaysAtPeak, trlDaysAtPeakMode,
                trlDateFrom, trlDateTo,
                vatosCuntdownPeak, vatosCuntdownPeakMode, vatosCuntdownDays, vatosCuntdownDaysAtPeak, vatosCuntdownDaysAtPeakMode,
                vatosCuntdownDateFrom, vatosCuntdownDateTo,
                billboardPeak, billboardPeakMode, billboardWeeks, billboardWeeksAtPeak, billboardWeeksAtPeakMode,
                billboardDateFrom, billboardDateTo,
                seasonalChartPeak, seasonalChartSeasons,
                seasonalChartDateFrom, seasonalChartDateTo, seasonalChartSeason,
                yearlyChartPeak, yearlyChartYears,
                yearlyChartDateFrom, yearlyChartDateTo,
                sortBy, sortDirection, sortBy2, sortDirection2, sortBy3, sortDirection3, randomSeed, perPage, page * perPage,
                includeExpensiveStats, null
        );
        return listSongs(query);
    }

    /** One page of the songs matching the query, linked versions as one card when they count together. */
    public List<SongCardDTO> listSongs(SongStatsQuery query) {
        VersionView versions = versionView(query);
        List<SongCardDTO> songs = mapSongRows(songRepository.findSongsWithStats(query, versions));
        if (versions.combined()) {
            markLinkedSongs(songs, query);
        }
        populateSongItunesPresence(songs);
        return songs;
    }

    /** With "Combine linked songs" on, only the main version among the matching ones is listed. */
    private VersionView versionView(SongStatsQuery query) {
        if (!appConfigService.isCombineLinkedSongsEnabled()) {
            return VersionView.SEPARATE;
        }
        return new VersionView(true, songLinkService.hiddenVersions(songRepository.findMatchingLinkedSongIds(query)));
    }

    private List<SongCardDTO> mapSongRows(List<SongStatsRow> results) {
        List<SongCardDTO> songs = new ArrayList<>();
        for (SongStatsRow row : results) {
            SongCardDTO dto = new SongCardDTO();
            dto.setId(row.id());
            dto.setName(row.name());
            dto.setArtistName(row.artistName());
            dto.setArtistId(row.artistId());
            dto.setAlbumName(row.albumName());
            dto.setAlbumId(row.albumId());
            dto.setGenreId(row.genreId());
            dto.setGenreName(row.genreName());
            dto.setSubgenreId(row.subgenreId());
            dto.setSubgenreName(row.subgenreName());
            dto.setLanguageId(row.languageId());
            dto.setLanguageName(row.languageName());
            dto.setEthnicityId(row.ethnicityId());
            dto.setEthnicityName(row.ethnicityName());
            dto.setReleaseDate(row.releaseDate() != null ? DateFormatUtils.formatPlayDate(row.releaseDate()) : null);
            dto.setLengthSeconds(row.lengthSeconds());
            dto.setHasImage(row.hasImage());
            dto.setGenderName(row.genderName());
            dto.setGenderId(row.genderId());
            dto.setPlayCount(row.playCount());
            dto.setVatitoPlayCount(row.vatitoPlayCount());
            dto.setRobertloverPlayCount(row.robertloverPlayCount());

            long timeListened = row.timeListened();
            dto.setTimeListened(timeListened);
            dto.setTimeListenedFormatted(TimeFormatUtils.formatTime(timeListened));

            dto.setFirstListenedDate(row.firstListened() != null ? DateFormatUtils.formatPlayDate(row.firstListened()) : null);
            dto.setLastListenedDate(row.lastListened() != null ? DateFormatUtils.formatPlayDate(row.lastListened()) : null);
            dto.setDaysListened(row.daysListened());
            dto.setWeeksListened(row.weeksListened());
            dto.setMonthsListened(row.monthsListened());
            dto.setYearsListened(row.yearsListened());
            dto.setCountry(row.country());
            dto.setOrganized(row.organized());
            dto.setAlbumHasImage(row.albumHasImage());
            dto.setIsSingle(row.single());
            dto.setBirthDate(row.birthDate() != null ? DateFormatUtils.formatPlayDate(row.birthDate()) : null);
            dto.setDeathDate(row.deathDate() != null ? DateFormatUtils.formatPlayDate(row.deathDate()) : null);
            dto.setImageCount(row.imageCount());
            dto.setBillboardPeak(row.billboardPeak());
            dto.setBillboardWeeks(row.billboardWeeks());
            dto.setBillboardWeeksAtPeak(row.billboardWeeksAtPeak());
            dto.setSeasonalChartPeak(row.seasonalChartPeak());
            dto.setTrlDays(row.trlDays());
            dto.setTrlDaysAtPeak(row.trlDaysAtPeak());
            dto.setTrlPeak(row.trlPeak());
            dto.setVatosCuntdownDays(row.vatosCuntdownDays());
            dto.setVatosCuntdownDaysAtPeak(row.vatosCuntdownDaysAtPeak());
            dto.setVatosCuntdownPeak(row.vatosCuntdownPeak());
            dto.setWeeklyChartPeak(row.weeklyChartPeak());
            dto.setWeeklyChartWeeks(row.weeklyChartWeeks() != null ? row.weeklyChartWeeks() : 0);
            dto.setYearlyChartPeak(row.yearlyChartPeak());
            dto.setWeeklyChartPeakStartDate(row.weeklyChartPeakStartDate() != null ? DateFormatUtils.formatPlayDate(row.weeklyChartPeakStartDate()) : null);
            dto.setSeasonalChartPeakPeriod(row.seasonalChartPeakPeriod());
            dto.setYearlyChartPeakPeriod(row.yearlyChartPeakPeriod());
            dto.setFeaturedArtistCount(row.featuredArtistCount());
            dto.setAgeAtRelease(row.ageAtRelease());
            dto.setWeeklyChartPeakWeeks(row.weeklyChartPeakWeekCount());
            dto.setSeasonalChartPeakSeasons(row.seasonalChartPeakSeasonCount());
            dto.setYearlyChartPeakYears(row.yearlyChartPeakYearCount());
            dto.setTrackNumber(row.trackNumber());

            if (dto.getLengthSeconds() != null) {
                int minutes = dto.getLengthSeconds() / 60;
                int seconds = dto.getLengthSeconds() % 60;
                dto.setLengthFormatted(String.format("%d:%02d", minutes, seconds));
            }

            songs.add(dto);
        }
        return songs;
    }

    private boolean requiresExpensiveStatsForSort(String... sortFields) {
        if (sortFields == null) {
            return false;
        }
        for (String sortField : sortFields) {
            if (sortField == null || sortField.isBlank()) {
                continue;
            }
            switch (sortField) {
                case "billboard_peak", "billboard_weeks", "billboard_weeks_at_peak",
                        "days_listened", "weeks_listened", "months_listened", "years_listened", "consistency",
                        "seasonal_chart_peak",
                        "trl_days", "trl_days_at_peak", "trl_peak",
                        "vatos_cuntdown_days", "vatos_cuntdown_days_at_peak", "vatos_cuntdown_peak",
                        "weekly_chart_peak", "weekly_chart_weeks", "weekly_chart_peak_weeks",
                        "yearly_chart_peak" -> {
                    return true;
                }
                default -> {
                }
            }
        }
        return false;
    }

    /** Flags the cards standing for several versions and lists how their plays split. */
    private void markLinkedSongs(List<SongCardDTO> songs, SongStatsQuery query) {
        Map<Integer, List<VersionPlays>> versionsBySong = songRepository.findVersionPlays(
                songs.stream().map(SongCardDTO::getId).toList(), query);
        for (SongCardDTO song : songs) {
            List<VersionPlays> versions = versionsBySong.getOrDefault(song.getId(), List.of());
            song.setLinkedSongGroup(versions.size() > 1);
            song.setLinkedSongCount(Math.max(1, versions.size()));
            song.setTotalPlayBreakdownItems(buildSongPlayBreakdownItems(versions, VersionPlays::plays, false));
            song.setPrimaryPlayBreakdownItems(buildSongPlayBreakdownItems(versions, VersionPlays::vatitoPlays, true));
            song.setLegacyPlayBreakdownItems(buildSongPlayBreakdownItems(versions, VersionPlays::robertloverPlays, true));
        }
    }

    private List<String> buildSongPlayBreakdownItems(List<VersionPlays> versions,
                                                     ToIntFunction<VersionPlays> countExtractor,
                                                     boolean suppressZeroCounts) {
        boolean includeArtist = versions.stream().map(VersionPlays::artistName).distinct().count() > 1;
        List<String> items = versions.stream()
                .filter(version -> !suppressZeroCounts || countExtractor.applyAsInt(version) > 0)
                .map(version -> (includeArtist ? version.artistName() + " - " : "") + version.name()
                        + (version.albumName() == null || version.albumName().isBlank() ? "" : " (" + version.albumName() + ")")
                        + ": " + String.format(Locale.US, "%,d", countExtractor.applyAsInt(version)))
                .toList();
        return items.size() > 1 ? items : List.of();
    }

    public long countSongs(SongStatsQuery query) {
        return songRepository.countSongsWithFilters(query, versionView(query));
    }

    /** Item counts of the filtered songs per gender, genre, ethnicity, language and country, for the breakdown tiles. */
    public CatalogBreakdownCounts countSongBreakdowns(SongStatsQuery query) {
        return songRepository.countSongBreakdownsWithFilters(query, versionView(query));
    }

    public Optional<Song> getSongById(Integer id) {
        String sql = """
            SELECT s.id, s.artist_id, s.album_id, s.name, s.length_seconds, s.is_single,
                   s.track_number, s.override_genre_id, s.override_subgenre_id, s.override_language_id,
                   s.override_gender_id, s.override_ethnicity_id, s.release_date, s.album_added_date, s.organized,
                   s.creation_date, s.update_date,
                   al.override_genre_id as album_genre_id,
                   al.override_subgenre_id as album_subgenre_id,
                   al.override_language_id as album_language_id,
                   ar.genre_id as artist_genre_id,
                   ar.subgenre_id as artist_subgenre_id,
                   ar.language_id as artist_language_id,
                   ar.gender_id as artist_gender_id,
                   ar.ethnicity_id as artist_ethnicity_id
            FROM Song s
            INNER JOIN Artist ar ON s.artist_id = ar.id
            LEFT JOIN Album al ON s.album_id = al.id
            WHERE s.id = ?
            """;
        
        List<Song> results = jdbcTemplate.query(sql, (rs, rowNum) -> {
            Song song = new Song();
            song.setId(rs.getInt("id"));
            song.setArtistId(rs.getInt("artist_id"));
            
            int albumId = rs.getInt("album_id");
            song.setAlbumId(rs.wasNull() ? null : albumId);
            
            song.setName(rs.getString("name"));
            
            int length = rs.getInt("length_seconds");
            song.setLengthSeconds(rs.wasNull() ? null : length);
            
            song.setIsSingle(rs.getInt("is_single") == 1);
            
            int trackNum = rs.getInt("track_number");
            song.setTrackNumber(rs.wasNull() ? null : trackNum);
            
            int genreId = rs.getInt("override_genre_id");
            song.setOverrideGenreId(rs.wasNull() ? null : genreId);
            
            int subgenreId = rs.getInt("override_subgenre_id");
            song.setOverrideSubgenreId(rs.wasNull() ? null : subgenreId);
            
            int languageId = rs.getInt("override_language_id");
            song.setOverrideLanguageId(rs.wasNull() ? null : languageId);
            
            int genderId = rs.getInt("override_gender_id");
            song.setOverrideGenderId(rs.wasNull() ? null : genderId);
            
            int ethnicityId = rs.getInt("override_ethnicity_id");
            song.setOverrideEthnicityId(rs.wasNull() ? null : ethnicityId);
            
            int organizedVal = rs.getInt("organized");
            song.setOrganized(rs.wasNull() ? null : organizedVal == 1);
            
            // Set inherited values from Album
            int albumGenreId = rs.getInt("album_genre_id");
            song.setAlbumGenreId(rs.wasNull() ? null : albumGenreId);
            
            int albumSubgenreId = rs.getInt("album_subgenre_id");
            song.setAlbumSubgenreId(rs.wasNull() ? null : albumSubgenreId);
            
            int albumLanguageId = rs.getInt("album_language_id");
            song.setAlbumLanguageId(rs.wasNull() ? null : albumLanguageId);
            
            // Set inherited values from Artist
            int artistGenreId = rs.getInt("artist_genre_id");
            song.setArtistGenreId(rs.wasNull() ? null : artistGenreId);
            
            int artistSubgenreId = rs.getInt("artist_subgenre_id");
            song.setArtistSubgenreId(rs.wasNull() ? null : artistSubgenreId);
            
            int artistLanguageId = rs.getInt("artist_language_id");
            song.setArtistLanguageId(rs.wasNull() ? null : artistLanguageId);
            
            int artistGenderId = rs.getInt("artist_gender_id");
            song.setArtistGenderId(rs.wasNull() ? null : artistGenderId);
            
            int artistEthnicityId = rs.getInt("artist_ethnicity_id");
            song.setArtistEthnicityId(rs.wasNull() ? null : artistEthnicityId);
            
            // Try multiple methods to read release_date from SQLite
            java.sql.Date releaseDate = null;
            try {
                // Try getting as Date object first
                releaseDate = rs.getDate("release_date");
            } catch (Exception e1) {
                // If that fails, try as string
                try {
                    String releaseDateStr = rs.getString("release_date");
                    if (releaseDateStr != null && !releaseDateStr.isEmpty()) {
                        // Try parsing as long (timestamp)
                        try {
                            long timestamp = Long.parseLong(releaseDateStr);
                            releaseDate = new java.sql.Date(timestamp);
                        } catch (NumberFormatException e2) {
                            // Try parsing as date string
                            releaseDate = DateFormatUtils.parseDate(releaseDateStr);
                        }
                    }
                } catch (Exception e2) {
                    // Date parsing failed, leave as null
                }
            }
            song.setReleaseDate(releaseDate);
            song.setAlbumAddedDate(DateFormatUtils.parseDate(rs.getString("album_added_date")));
            
            // Robust timestamp parsing for SQLite date-only values
            String creation = rs.getString("creation_date");
            String update = rs.getString("update_date");
            song.setCreationDate(DateFormatUtils.parseTimestamp(creation));
            song.setUpdateDate(DateFormatUtils.parseTimestamp(update));
            
            return song;
        }, id);
        
        return results.isEmpty() ? Optional.empty() : Optional.of(results.get(0));
    }
    
    public Song saveSong(Song song) {
        // Get the old song data to check if name, artist or album changed
        String oldName = null;
        Integer oldArtistId = null;
        Integer oldAlbumId = null;
        String oldAlbumAddedDate = null;
        try {
            Map<String, Object> oldData = jdbcTemplate.queryForMap(
                "SELECT name, artist_id, album_id, album_added_date FROM Song WHERE id = ?", song.getId());
            oldAlbumAddedDate = Objects.toString(oldData.get("album_added_date"), null);
            oldName = (String) oldData.get("name");
            oldArtistId = oldData.get("artist_id") != null ? ((Number) oldData.get("artist_id")).intValue() : null;
            oldAlbumId = oldData.get("album_id") != null ? ((Number) oldData.get("album_id")).intValue() : null;
        } catch (Exception e) {
            // Ignore if song doesn't exist
        }
        boolean albumChanged = !Objects.equals(oldAlbumId, song.getAlbumId());
        String albumAddedDate = song.getAlbumId() != null ? isoDate(song.getAlbumAddedDate()) : null;
        if (albumChanged && Objects.equals(albumAddedDate, oldAlbumAddedDate)) {
            albumAddedDate = null; // an untouched date belongs to the old album
        }
        
        String sql = """
            UPDATE Song 
            SET name = ?, artist_id = ?, album_id = ?, release_date = ?, album_added_date = ?,
                length_seconds = ?, track_number = ?, is_single = ?,
                override_genre_id = ?, override_subgenre_id = ?, override_language_id = ?,
                override_gender_id = ?, override_ethnicity_id = ?, organized = ?,
                update_date = CURRENT_TIMESTAMP
            WHERE id = ?
            """;
        
        jdbcTemplate.update(sql, 
            song.getName(),
            song.getArtistId(),
            song.getAlbumId(),
            isoDate(song.getReleaseDate()),
            albumAddedDate,
            song.getLengthSeconds(),
            song.getTrackNumber(),
            song.getIsSingle() ? 1 : 0,
            song.getOverrideGenreId(),
            song.getOverrideSubgenreId(),
            song.getOverrideLanguageId(),
            song.getOverrideGenderId(),
            song.getOverrideEthnicityId(),
            song.getOrganized() != null && song.getOrganized() ? 1 : 0,
            song.getId()
        );
        
        // If song name changed, update plays
        if (oldName != null && !oldName.equals(song.getName())) {
            updatePlaysForSongNameChange(song.getId(), song.getName());
        }
        
        // If album changed, update plays with new album name
        if (albumChanged) {
            String newAlbumName = song.getAlbumId() != null ? getAlbumName(song.getAlbumId()) : null;
            updatePlaysForSongAlbumChange(song.getId(), newAlbumName);
        }

        // If artist changed, update plays with the new artist name
        boolean artistChanged = oldArtistId != null && song.getArtistId() != null && !oldArtistId.equals(song.getArtistId());
        if (artistChanged) {
            jdbcTemplate.update("UPDATE Play SET artist = ? WHERE song_id = ?", getArtistName(song.getArtistId()), song.getId());
        }

        // Only try to match unmatched plays if name, artist or album changed (expensive operation)
        boolean nameChanged = oldName != null && !oldName.equals(song.getName());
        if (nameChanged || artistChanged || albumChanged) {
            tryMatchUnmatchedPlaysForSong(song);
        }
        
        return song;
    }
    
    /**
     * Update the song name in all plays for this song
     */
    private void updatePlaysForSongNameChange(int songId, String newSongName) {
        String sql = "UPDATE Play SET song = ? WHERE song_id = ?";
        jdbcTemplate.update(sql, newSongName, songId);
    }
    
    /**
     * Update the album name in all plays for this song
     */
    private void updatePlaysForSongAlbumChange(int songId, String newAlbumName) {
        String sql = "UPDATE Play SET album = ? WHERE song_id = ?";
        jdbcTemplate.update(sql, newAlbumName, songId);
    }
    
    /**
     * Try to match unmatched plays to this song.
     * Looks for plays where artist, album, and song name match.
     */
    private void tryMatchUnmatchedPlaysForSong(Song song) {
        // Get artist name
        String artistName = getArtistName(song.getArtistId());
        if (artistName == null) return;
        
        // Get album name (may be null for singles)
        String albumName = song.getAlbumId() != null ? getAlbumName(song.getAlbumId()) : null;
        
        // Try to match unmatched plays and update their canonical names
        String sql = """
            UPDATE Play 
            SET song_id = ?,
                artist = ?,
                album = ?,
                song = ?
            WHERE song_id IS NULL
            AND LOWER(COALESCE(artist, '')) = LOWER(?)
            AND LOWER(COALESCE(album, '')) = LOWER(?)
            AND LOWER(COALESCE(song, '')) = LOWER(?)
            """;
        
        jdbcTemplate.update(sql, 
            song.getId(),
            artistName,
            albumName != null ? albumName : "",
            song.getName(),
            artistName,
            albumName != null ? albumName : "",
            song.getName()
        );
    }
    
    public void updateSongImage(Integer id, byte[] imageData) {
        String sql = "UPDATE Song SET single_cover = ? WHERE id = ?";
        jdbcTemplate.update(sql, imageData, id);
    }
    
    public byte[] getSongImage(Integer id) {
        // Priority: 1) single_cover, 2) first SongImage gallery image, 3) album image, 4) first album gallery image
        String sql = """
            SELECT COALESCE(
                s.single_cover,
                (SELECT image FROM SongImage WHERE song_id = s.id ORDER BY display_order ASC LIMIT 1),
                a.image,
                (SELECT image FROM AlbumImage WHERE album_id = a.id ORDER BY display_order ASC LIMIT 1)
            ) as image
            FROM Song s
            LEFT JOIN Album a ON s.album_id = a.id
            WHERE s.id = ?
            """;
        try {
            return jdbcTemplate.queryForObject(sql, (rs, rowNum) -> rs.getBytes("image"), id);
        } catch (Exception e) {
            return null;
        }
    }
    
    /** The app's cover rule: album image, first album gallery image, single_cover, first SongImage gallery image. */
    public byte[] getSongCover(Integer id) {
        String sql = """
            SELECT COALESCE(
                a.image,
                (SELECT image FROM AlbumImage WHERE album_id = a.id ORDER BY display_order ASC LIMIT 1),
                s.single_cover,
                (SELECT image FROM SongImage WHERE song_id = s.id ORDER BY display_order ASC LIMIT 1)
            ) as image
            FROM Song s
            LEFT JOIN Album a ON s.album_id = a.id
            WHERE s.id = ?
            """;
        try {
            return jdbcTemplate.queryForObject(sql, (rs, rowNum) -> rs.getBytes("image"), id);
        } catch (Exception e) {
            return null;
        }
    }

    // Get only the song's own image (single_cover), not falling back to album
    public byte[] getSongOwnImage(Integer id) {
        String sql = "SELECT single_cover FROM Song WHERE id = ?";
        try {
            return jdbcTemplate.queryForObject(sql, (rs, rowNum) -> rs.getBytes("single_cover"), id);
        } catch (Exception e) {
            return null;
        }
    }

    public List<Map<String, Object>> getSecondaryImageMetadata(Integer songId) {
        List<Map<String, Object>> images = jdbcTemplate.queryForList(
                "SELECT id, COALESCE(display_order, 0) AS displayOrder FROM SongImage WHERE song_id = ? ORDER BY display_order", songId);
        // The first gallery image is the default when there is no single cover.
        return !images.isEmpty() && !hasSongOwnImage(songId) ? images.subList(1, images.size()) : images;
    }

    public boolean hasSongOwnImage(Integer songId) {
        return Boolean.TRUE.equals(jdbcTemplate.queryForObject("SELECT EXISTS(SELECT 1 FROM Song WHERE id = ? AND length(single_cover) > 0)", Boolean.class, songId));
    }

    public int getSecondaryImageCount(Integer songId) {
        return songImageRepository.countBySongId(songId);
    }

    public byte[] getSecondaryImage(Integer imageId) {
        return songImageRepository.findById(imageId)
                .map(SongImage::getImage)
                .orElse(null);
    }

    /**
     * Check if an image already exists for this song (either as single_cover or in gallery).
     * Uses byte length first for speed, then compares actual data.
     */
    public boolean isDuplicateImage(Integer songId, byte[] imageData) {
        if (imageData == null || imageData.length == 0) return false;
        
        // Check against single_cover
        byte[] singleCover = getSongOwnImage(songId);
        if (singleCover != null && singleCover.length == imageData.length && java.util.Arrays.equals(singleCover, imageData)) {
            return true;
        }
        
        // Check against gallery images
        List<SongImage> galleryImages = songImageRepository.findBySongIdOrderByDisplayOrderAsc(songId);
        for (SongImage existing : galleryImages) {
            byte[] existingData = existing.getImage();
            if (existingData != null && existingData.length == imageData.length && java.util.Arrays.equals(existingData, imageData)) {
                return true;
            }
        }
        
        return false;
    }

    /**
     * Add a secondary image to the song gallery.
     * @return true if image was added, false if it was a duplicate and skipped
     */
    public boolean addSecondaryImage(Integer songId, byte[] imageData) {
        // Check for duplicates first
        if (isDuplicateImage(songId, imageData)) {
            return false; // Skip duplicate
        }
        
        Integer maxOrder = songImageRepository.getMaxDisplayOrder(songId);
        SongImage image = new SongImage();
        image.setSongId(songId);
        image.setImage(imageData);
        image.setDisplayOrder(maxOrder + 1);
        image.setCreationDate(new java.sql.Timestamp(System.currentTimeMillis()));
        songImageRepository.save(image);
        return true;
    }

    @Transactional
    public void deleteSecondaryImage(Integer imageId) {
        songImageRepository.deleteById(imageId);
    }

    @Transactional
    public void swapToDefault(Integer songId, Integer imageId) {
        // Get the current default image from the main Song table (single_cover only, not album fallback)
        byte[] currentDefault = getSongOwnImage(songId);

        // Get the secondary image to promote
        SongImage secondaryImage = songImageRepository.findById(imageId)
                .orElseThrow(() -> new IllegalArgumentException("Image not found: " + imageId));

        // Set the secondary image as the new default
        updateSongImage(songId, secondaryImage.getImage());

        // If there was a previous default, move it to secondary images
        if (currentDefault != null && currentDefault.length > 0) {
            // Update the secondary image record with the old default
            secondaryImage.setImage(currentDefault);
            songImageRepository.save(secondaryImage);
        } else {
            // No previous default, just delete the secondary record
            songImageRepository.deleteById(imageId);
        }
    }

    public String getArtistName(int artistId) {
        try {
            return jdbcTemplate.queryForObject(
                    "SELECT name FROM Artist WHERE id = ?", String.class, artistId);
        } catch (Exception e) {
            return null;
        }
    }
    
    public String getAlbumName(int albumId) {
        try {
            return jdbcTemplate.queryForObject(
                    "SELECT name FROM Album WHERE id = ?", String.class, albumId);
        } catch (Exception e) {
            return null;
        }
    }
    
    public String getArtistCountry(Integer artistId) {
        String sql = "SELECT country FROM Artist WHERE id = ?";
        try {
            return jdbcTemplate.queryForObject(sql, String.class, artistId);
        } catch (Exception e) {
            return null;
        }
    }
    
    public Map<Integer, String> getGenres() {
        return lookupRepository.getAllGenres();
    }
    
    public Map<Integer, String> getSubGenres() {
        return lookupRepository.getAllSubGenres();
    }
    
    public Map<Integer, String> getLanguages() {
        return lookupRepository.getAllLanguages();
    }
    
    public Map<Integer, String> getGenders() {
        return lookupRepository.getAllGenders();
    }
    
    public Map<Integer, String> getEthnicities() {
        return lookupRepository.getAllEthnicities();
    }
    
    /**
     * Get only the distinct countries that exist in the Artist table (for filters)
     */
    public List<String> getCountries() {
        String sql = "SELECT DISTINCT country FROM Artist WHERE country IS NOT NULL AND country != '' ORDER BY country";
        return jdbcTemplate.queryForList(sql, String.class);
    }
    
    // NEW: total plays for a song (count plays for this song)
    public int getPlayCountForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM Play WHERE song_id IN (" + placeholders(ids) + ")",
                Integer.class, ids.toArray());
        return count != null ? count : 0;
    }

    // Get vatito (primary) play count for song
    public int getVatitoPlayCountForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        Object[] params = append(ids, "vatito");
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM Play WHERE song_id IN (" + placeholders(ids) + ") AND account = ?",
                Integer.class, params);
        return count != null ? count : 0;
    }
    
    // Get robertlover (legacy) play count for song
    public int getRobertloverPlayCountForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        Object[] params = append(ids, "robertlover");
        Integer count = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM Play WHERE song_id IN (" + placeholders(ids) + ") AND account = ?",
                Integer.class, params);
        return count != null ? count : 0;
    }

    // Get total listening time for a song
    public String getTotalListeningTimeForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        String sql = """
            SELECT SUM(COALESCE(s.length_seconds, 0)) as total_seconds
            FROM Play p
            INNER JOIN Song s ON p.song_id = s.id
            WHERE p.song_id IN (%s)
            """;
        
        try {
            Integer totalSeconds = jdbcTemplate.queryForObject(sql.formatted(placeholders(ids)), Integer.class, ids.toArray());
            if (totalSeconds == null || totalSeconds == 0) {
                return "-";
            }
            return formatDuration(totalSeconds);
        } catch (Exception e) {
            return "-";
        }
    }

    // Get first listened date for a song
    public String getFirstListenedDateForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        String sql = "SELECT MIN(play_date) FROM Play WHERE song_id IN (" + placeholders(ids) + ")";
        try {
            String date = jdbcTemplate.queryForObject(sql, String.class, ids.toArray());
            return DateFormatUtils.formatPlayDate(date);
        } catch (Exception e) {
            return "-";
        }
    }

    // Get first listened date for a song as LocalDate (for calculations)
    public java.time.LocalDate getFirstListenedDateAsLocalDateForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        String sql = "SELECT MIN(DATE(play_date)) FROM Play WHERE song_id IN (" + placeholders(ids) + ")";
        try {
            String dateStr = jdbcTemplate.queryForObject(sql, String.class, ids.toArray());
            return dateStr != null ? java.time.LocalDate.parse(dateStr) : null;
        } catch (Exception e) {
            return null;
        }
    }

    // Get last listened date for a song
    public String getLastListenedDateForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        String sql = "SELECT MAX(play_date) FROM Play WHERE song_id IN (" + placeholders(ids) + ")";
        try {
            String date = jdbcTemplate.queryForObject(sql, String.class, ids.toArray());
            return DateFormatUtils.formatPlayDate(date);
        } catch (Exception e) {
            return "-";
        }
    }

    // Get unique days played for a song
    public int getUniqueDaysPlayedForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        String sql = "SELECT COUNT(DISTINCT DATE(play_date)) FROM Play WHERE song_id IN (" + placeholders(ids) + ") AND play_date IS NOT NULL";
        try {
            Integer count = jdbcTemplate.queryForObject(sql, Integer.class, ids.toArray());
            return count != null ? count : 0;
        } catch (Exception e) {
            return 0;
        }
    }

    // Get unique weeks played for a song
    public int getUniqueWeeksPlayedForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        String sql = "SELECT COUNT(DISTINCT strftime('%Y-%W', play_date)) FROM Play WHERE song_id IN (" + placeholders(ids) + ") AND play_date IS NOT NULL";
        try {
            Integer count = jdbcTemplate.queryForObject(sql, Integer.class, ids.toArray());
            return count != null ? count : 0;
        } catch (Exception e) {
            return 0;
        }
    }

    // Get unique months played for a song
    public int getUniqueMonthsPlayedForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        String sql = "SELECT COUNT(DISTINCT strftime('%Y-%m', play_date)) FROM Play WHERE song_id IN (" + placeholders(ids) + ") AND play_date IS NOT NULL";
        try {
            Integer count = jdbcTemplate.queryForObject(sql, Integer.class, ids.toArray());
            return count != null ? count : 0;
        } catch (Exception e) {
            return 0;
        }
    }

    // Get unique years played for a song
    public int getUniqueYearsPlayedForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        String sql = "SELECT COUNT(DISTINCT strftime('%Y', play_date)) FROM Play WHERE song_id IN (" + placeholders(ids) + ") AND play_date IS NOT NULL";
        try {
            Integer count = jdbcTemplate.queryForObject(sql, Integer.class, ids.toArray());
            return count != null ? count : 0;
        } catch (Exception e) {
            return 0;
        }
    }

    public List<Integer> getEffectiveSongIdsForStats(int songId) {
        if (!appConfigService.isCombineLinkedSongsEnabled()) {
            return List.of(songId);
        }
        return songLinkService.getLinkedSongIds(songId);
    }

    private String placeholders(List<Integer> ids) {
        return String.join(",", ids.stream().map(id -> "?").toList());
    }

    private Object[] append(List<Integer> ids, Object value) {
        Object[] params = new Object[ids.size() + 1];
        for (int i = 0; i < ids.size(); i++) {
            params[i] = ids.get(i);
        }
        params[ids.size()] = value;
        return params;
    }

    // Delete song (only if it has no plays of its own; a linked version's plays stay with that version)
    public void deleteSong(Integer songId) {
        if (getOwnPlayCount(songId) > 0) {
            throw new IllegalStateException("Cannot delete song with existing plays");
        }
        jdbcTemplate.update("DELETE FROM Song WHERE id = ?", songId);
    }

    /** Plays of this version only, whatever it is linked to. */
    public int getOwnPlayCount(int songId) {
        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM Play WHERE song_id = ?", Integer.class, songId);
        return count != null ? count : 0;
    }

    public boolean songExists(Integer artistId, String name) {
        return songRepository.existsByArtistAndName(artistId, name);
    }

    // Create a new song
    public Song createSong(Song song) {
        String sql = """
            INSERT INTO Song (artist_id, album_id, name, release_date, album_added_date, length_seconds, track_number,
                             is_single, override_genre_id, override_subgenre_id, 
                             override_language_id, override_gender_id, override_ethnicity_id,
                             creation_date, update_date)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
            """;
        
        jdbcTemplate.update(sql,
            song.getArtistId(),
            song.getAlbumId(),
            song.getName(),
            isoDate(song.getReleaseDate()),
            song.getAlbumId() != null ? isoDate(song.getAlbumAddedDate()) : null,
            song.getLengthSeconds(),
            song.getTrackNumber(),
            song.getIsSingle() != null && song.getIsSingle() ? 1 : 0,
            song.getOverrideGenreId(),
            song.getOverrideSubgenreId(),
            song.getOverrideLanguageId(),
            song.getOverrideGenderId(),
            song.getOverrideEthnicityId()
        );
        
        // Get the ID of the newly created song
        Integer id = jdbcTemplate.queryForObject("SELECT last_insert_rowid()", Integer.class);
        song.setId(id);
        
        return song;
    }
    
    /** yyyy-MM-dd as stored in the database, or null. */
    private static String isoDate(java.sql.Date date) {
        return date != null ? date.toLocalDate().toString() : null;
    }

    /** A dd/MM/yyyy form value, or null when it is missing or not a date. */
    private static java.sql.Date parseFormDate(Object value) {
        if (!(value instanceof String text) || !text.matches("\\d{2}/\\d{2}/\\d{4}")) {
            return null;
        }
        String[] parts = text.split("/");
        return DateFormatUtils.parseDate(parts[2] + "-" + parts[1] + "-" + parts[0]);
    }

    // Create song from map (for API)
    public Integer createSong(java.util.Map<String, Object> data) {
        Song song = new Song();
        song.setName((String) data.get("name"));
        if (data.get("artistId") != null) {
            song.setArtistId(((Number) data.get("artistId")).intValue());
        }
        if (data.get("albumId") != null) {
            song.setAlbumId(((Number) data.get("albumId")).intValue());
        }
        song.setReleaseDate(parseFormDate(data.get("releaseDate")));
        song.setAlbumAddedDate(parseFormDate(data.get("albumAddedDate")));
        if (data.get("lengthSeconds") != null) {
            song.setLengthSeconds(((Number) data.get("lengthSeconds")).intValue());
        }
        if (data.get("trackNumber") != null) {
            song.setTrackNumber(((Number) data.get("trackNumber")).intValue());
        }
        Song created = createSong(song);
        return created.getId();
    }
    
    // Helper method to format duration from seconds
    private String formatDuration(int totalSeconds) {
        if (totalSeconds <= 0) return "-";
        
        long days = totalSeconds / 86400;
        long hours = (totalSeconds % 86400) / 3600;
        long minutes = (totalSeconds % 3600) / 60;
        long seconds = totalSeconds % 60;
        
        if (days > 0) {
            return String.format("%dd:%02d:%02d:%02d", days, hours, minutes, seconds);
        } else if (hours > 0) {
            return String.format("%d:%02d:%02d", hours, minutes, seconds);
        } else {
            return String.format("%d:%02d", minutes, seconds);
        }
    }

    // Get plays for a song with pagination
    public List<PlayDTO> getPlaysForSong(int songId, int page, int pageSize) {
        int offset = page * pageSize;
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        String sql = """
            SELECT 
                p.id,
                p.play_date,
                s.name as song_name,
                s.id as song_id,
                a.name as album_name,
                a.id as album_id,
                ar.name as artist_name,
                ar.id as artist_id,
                p.account
            FROM Play p
            INNER JOIN Song s ON p.song_id = s.id
            INNER JOIN Artist ar ON s.artist_id = ar.id
            LEFT JOIN Album a ON s.album_id = a.id
            WHERE s.id IN (%s)
            ORDER BY p.play_date DESC
            LIMIT ? OFFSET ?
            """.formatted(placeholders(ids));
        
        Object[] params = new Object[ids.size() + 2];
        for (int i = 0; i < ids.size(); i++) params[i] = ids.get(i);
        params[ids.size()] = pageSize;
        params[ids.size() + 1] = offset;
        return jdbcTemplate.query(sql, (rs, rowNum) -> {
            PlayDTO dto = new PlayDTO();
            dto.setId(rs.getInt("id"));
            dto.setPlayDate(rs.getString("play_date"));
            dto.setSongName(rs.getString("song_name"));
            dto.setSongId(rs.getInt("song_id"));
            dto.setAlbumName(rs.getString("album_name"));
            int albumId = rs.getInt("album_id");
            dto.setAlbumId(rs.wasNull() ? null : albumId);
            dto.setArtistName(rs.getString("artist_name"));
            dto.setArtistId(rs.getInt("artist_id"));
            dto.setAccount(rs.getString("account"));
            return dto;
        }, params);
    }
    
    // Count total plays for a song
    public long countPlaysForSong(int songId) {
        List<Integer> ids = getEffectiveSongIdsForStats(songId);
        String sql = "SELECT COUNT(*) FROM Play WHERE song_id IN (" + placeholders(ids) + ")";
        Long count = jdbcTemplate.queryForObject(sql, Long.class, ids.toArray());
        return count != null ? count : 0;
    }
    
    
    // ============================================
    // Featured Artists Methods
    // ============================================
    
    /**
     * Get all featured artists for a song
     */
    public List<FeaturedArtistDTO> getFeaturedArtistsForSong(int songId) {
        String sql = """
            SELECT sfa.artist_id, a.name as artist_name
            FROM SongFeaturedArtist sfa
            INNER JOIN Artist a ON sfa.artist_id = a.id
            WHERE sfa.song_id = ?
            ORDER BY a.name
            """;
        
        return jdbcTemplate.query(sql, (rs, rowNum) -> {
            FeaturedArtistDTO dto = new FeaturedArtistDTO();
            dto.setArtistId(rs.getInt("artist_id"));
            dto.setArtistName(rs.getString("artist_name"));
            return dto;
        }, songId);
    }
    
    /**
     * Search artists by name for the featured artists autocomplete
     */
    public List<FeaturedArtistDTO> searchArtists(String query, int limit) {
        String sql = """
            SELECT id, name
            FROM Artist
            WHERE LOWER(name) LIKE LOWER(?)
            ORDER BY name
            LIMIT ?
            """;
        
        return jdbcTemplate.query(sql, (rs, rowNum) -> {
            FeaturedArtistDTO dto = new FeaturedArtistDTO();
            dto.setArtistId(rs.getInt("id"));
            dto.setArtistName(rs.getString("name"));
            return dto;
        }, "%" + query + "%", limit);
    }
    
    /**
     * Save featured artists for a song (replaces all existing)
     */
    @Transactional
    public void saveFeaturedArtists(int songId, List<Integer> artistIds) {
        // First, delete all existing featured artists for this song
        jdbcTemplate.update("DELETE FROM SongFeaturedArtist WHERE song_id = ?", songId);
        
        // Then insert the new ones
        if (artistIds != null && !artistIds.isEmpty()) {
            String insertSql = "INSERT INTO SongFeaturedArtist (song_id, artist_id, creation_date) VALUES (?, ?, CURRENT_TIMESTAMP)";
            for (Integer artistId : artistIds) {
                jdbcTemplate.update(insertSql, songId, artistId);
            }
        }
    }
    
    // Search songs by artist and song name for API
    public List<Map<String, Object>> searchSongs(String artistQuery, String songQuery, int limit) {
        StringBuilder sql = new StringBuilder(
            "SELECT s.id, s.name, a.id as artist_id, a.name as artist_name, al.name as album_name, " +
            "CASE WHEN s.single_cover IS NOT NULL OR EXISTS (SELECT 1 FROM SongImage WHERE song_id = s.id) THEN 1 ELSE 0 END as has_image, " +
            library.util.CoverUrls.SONG_COVER_COLUMNS_SQL + " " +
            "FROM Song s " +
            "JOIN Artist a ON s.artist_id = a.id " +
            "LEFT JOIN Album al ON s.album_id = al.id " +
            "WHERE 1=1 "
        );
        
        List<Object> params = new ArrayList<>();
        
        // Use normalized search (strip accents and special chars) and SQL normalization
        boolean hasArtist = artistQuery != null && !artistQuery.trim().isEmpty();
        boolean hasSong = songQuery != null && !songQuery.trim().isEmpty();
        String normalizedArtist = hasArtist ? library.util.StringNormalizer.normalizeForSearch(artistQuery) : null;
        String normalizedSong = hasSong ? library.util.StringNormalizer.normalizeForSearch(songQuery) : null;

        if (hasArtist && hasSong && normalizedArtist != null && normalizedArtist.equals(normalizedSong)) {
            // Unified search: match either artist OR song name
            sql.append("AND (" + library.util.StringNormalizer.sqlNormalizeColumn("a.name") + " LIKE ? OR " + library.util.StringNormalizer.sqlNormalizeColumn("s.name") + " LIKE ?) ");
            params.add("%" + normalizedArtist + "%");
            params.add("%" + normalizedSong + "%");
        } else {
            // Separate filters: match both if provided
            if (hasArtist) {
                sql.append("AND " + library.util.StringNormalizer.sqlNormalizeColumn("a.name") + " LIKE ? ");
                params.add("%" + normalizedArtist + "%");
            }

            if (hasSong) {
                sql.append("AND " + library.util.StringNormalizer.sqlNormalizeColumn("s.name") + " LIKE ? ");
                params.add("%" + normalizedSong + "%");
            }
        }
        
        sql.append("ORDER BY a.name, s.name ");
        
        // Only apply limit if > 0
        if (limit > 0) {
            sql.append("LIMIT ?");
            params.add(limit);
        }
        
        return jdbcTemplate.query(sql.toString(), (rs, rowNum) -> {
            Map<String, Object> song = new java.util.HashMap<>();
            song.put("id", rs.getInt("id"));
            song.put("name", rs.getString("name"));
            song.put("artistId", rs.getInt("artist_id"));
            song.put("artistName", rs.getString("artist_name"));
            song.put("albumName", rs.getString("album_name"));
            song.put("hasImage", rs.getInt("has_image") == 1);
            song.put("coverUrl", library.util.CoverUrls.song(rs));
            return song;
        }, params.toArray());
    }
    
    // ============= RANKING METHODS =============

    /** How linked songs count towards the ranks: all together, or each on its own with the setting off. */
    public SongVersions songVersions() {
        return appConfigService.isCombineLinkedSongsEnabled() ? songLinkService.mainVersions() : SongVersions.SEPARATE;
    }

    /** Ranks that go to the earlier first play on equal plays; the others go straight to the lower id. */
    private static final Set<String> FIRST_PLAY_TIEBREAK =
            Set.of("gender", "genre", "subgenre", "ethnicity", "language", "country");

    /**
     * Get all rankings for a song in a single query (optimized), without the ones it does not have.
     * Keys: "overall", "gender", "genre", "subgenre", "ethnicity", "language", "country", "artist", "album",
     * "releaseYear", "spanishRap". Linked versions rank as one song with their plays added up, which belongs to a
     * genre, album, etc. when any of its versions does.
     */
    public Map<String, Integer> getAllSongRankings(int songId) {
        return getAllSongRankings(songId, 0);
    }

    /** The rankings the song would have with this many more plays. */
    public Map<String, Integer> getAllSongRankings(int songId, int extraPlays) {
        Map<String, String> keys = new LinkedHashMap<>(RankNeighborsService.SONG_KEYS);
        keys.put(RankNeighborsService.OVERALL, "1");
        String columns = keys.entrySet().stream().map(key -> key.getValue() + " AS k_" + key.getKey())
                .collect(Collectors.joining(", "));
        String ranks = keys.keySet().stream().map(key -> "CASE WHEN MAX(t.k_%1$s) IS NOT NULL THEN 1 + COUNT(DISTINCT CASE WHEN b.k_%1$s = t.k_%1$s AND %2$s THEN b.entry_id END) END AS %1$s"
                .formatted(key, FIRST_PLAY_TIEBREAK.contains(key) ? "b.ahead_first_play" : "b.ahead_id"))
                .collect(Collectors.joining(",\n"));
        String sql = """
            WITH %s, base AS MATERIALIZED (
                SELECT s.id, COALESCE(se.entry_id, s.id) AS entry_id, COALESCE(pt.play_count, 0) AS plays,
                       COALESCE(pt.first_play, '') AS first_play, %s
                FROM Song s
                INNER JOIN Artist ar ON s.artist_id = ar.id
                LEFT JOIN Album alb ON s.album_id = alb.id
                LEFT JOIN song_entry se ON se.song_id = s.id
                LEFT JOIN play_totals pt ON pt.entry_id = COALESCE(se.entry_id, s.id)
            ), target AS MATERIALIZED (
                SELECT base.*, plays + ? AS own_plays FROM base WHERE id = ?
            ), ahead AS (
                SELECT b.*, b.plays > t.own_plays OR b.entry_id < t.entry_id AS ahead_id,
                       b.plays > t.own_plays OR b.first_play < t.first_play
                           OR (b.first_play = t.first_play AND b.entry_id < t.entry_id) AS ahead_first_play
                FROM base b CROSS JOIN target t
                WHERE b.entry_id <> t.entry_id AND b.plays >= t.own_plays
            )
            SELECT %s
            FROM target t LEFT JOIN ahead b ON 1 = 1
            """.formatted(songVersions().playTotalsCte(), columns, ranks);

        Map<String, Integer> rankings = new HashMap<>();
        jdbcTemplate.query(sql, rs -> {
            for (String key : keys.keySet()) {
                Integer rank = (Integer) rs.getObject(key);
                if (rank != null) rankings.put(key, rank);
            }
        }, extraPlays, songId);
        return rankings;
    }

    /** The song's rank among the plays of one year with this many more plays, or null without plays that year. */
    public Integer getSongRankInYear(int songId, int year, int extraPlays) {
        SongVersions versions = songVersions();
        int entry = versions.entryOf(songId);
        return jdbcTemplate.queryForObject("""
            WITH %s, totals AS MATERIALIZED (
                SELECT COALESCE(se.entry_id, p.song_id) AS entry_id, COUNT(*) AS plays
                FROM Play p LEFT JOIN song_entry se ON se.song_id = p.song_id
                WHERE p.song_id IS NOT NULL AND p.play_date >= ? AND p.play_date < ?
                GROUP BY 1
            ), own AS (
                SELECT COALESCE((SELECT plays FROM totals WHERE entry_id = ?), 0) + ? AS plays
            )
            SELECT CASE WHEN own.plays > 0 THEN 1 + (
                SELECT COUNT(*) FROM totals t
                WHERE t.entry_id <> ? AND (t.plays > own.plays OR (t.plays = own.plays AND t.entry_id < ?))) END
            FROM own
            """.formatted(versions.cte()), Integer.class,
                year + "-01-01", (year + 1) + "-01-01", entry, extraPlays, entry, entry);
    }

    /** How many songs there are, linked versions counting once. */
    public int getSongCount() {
        Integer count = jdbcTemplate.queryForObject("SELECT COUNT(*) FROM Song", Integer.class);
        SongVersions versions = songVersions();
        long hidden = versions.entryBySong().entrySet().stream().filter(e -> !e.getKey().equals(e.getValue())).count();
        return count != null ? (int) (count - hidden) : 0;
    }

    /**
     * Get the release year for a song (from song's release_date or album's release_date).
     */
    public Integer getSongReleaseYear(int songId) {
        String sql = """
            SELECT strftime('%Y', COALESCE(s.release_date, alb.release_date)) as release_year
            FROM Song s
            LEFT JOIN Album alb ON s.album_id = alb.id
            WHERE s.id = ?
            """;

        try {
            String yearStr = jdbcTemplate.queryForObject(sql, String.class, songId);
            return yearStr != null ? Integer.parseInt(yearStr) : null;
        } catch (Exception e) {
            return null;
        }
    }

    /**
     * Check if a song is in the Spanish Rap category (effective genre=Rap AND effective language=Spanish)
     */
    public boolean isSongSpanishRap(int songId) {
        String sql = """
            SELECT COUNT(*) FROM Song s
            INNER JOIN Artist ar ON s.artist_id = ar.id
            LEFT JOIN Album alb ON s.album_id = alb.id
            INNER JOIN Genre g ON COALESCE(s.override_genre_id, alb.override_genre_id, ar.genre_id) = g.id
            INNER JOIN Language l ON COALESCE(s.override_language_id, alb.override_language_id, ar.language_id) = l.id
            WHERE s.id = ? AND g.name = 'Rap' AND l.name = 'Spanish'
            """;
        try {
            Integer count = jdbcTemplate.queryForObject(sql, Integer.class, songId);
            return count != null && count > 0;
        } catch (Exception e) {
            return false;
        }
    }
}
