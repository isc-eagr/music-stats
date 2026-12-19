package library.controller;

import library.dto.FeaturedArtistDTO;
import library.dto.BreakdownDTO;
import library.dto.CatalogBreakdownCounts;
import library.dto.SongCardDTO;
import library.entity.Album;
import library.entity.Artist;
import library.entity.Song;
import library.repository.LookupRepository;
import library.service.AppConfigService;
import library.service.AlbumService;
import library.service.ArtistService;
import library.service.ChartService;
import library.service.SongService;
import library.service.SongLinkService;
import library.service.TagService;
import library.service.ItunesService;
import library.service.TrlService;
import library.service.PcService;
import library.service.BillboardHot100Service;
import library.service.DetailAssociationsService;
import library.service.DetailChartHistoryService;
import library.service.DetailPlaysService;
import library.util.CatalogLimit;
import library.util.DateFormatUtils;
import library.util.SongGeneralSummaries;
import library.util.ArtistFilterMode;
import library.service.iTunesLibraryService;
import jakarta.servlet.http.HttpServletRequest;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.WebDataBinder;
import org.springframework.web.bind.annotation.*;
import org.springframework.http.ResponseEntity;
import org.springframework.web.multipart.MultipartFile;

import java.sql.Date;
import java.util.List;
import java.util.Map;
import java.util.HashMap;
import java.util.Optional;

@Controller
@RequestMapping("/songs")
public class SongController {
    
    private final SongService songService;
    private final ChartService chartService;
    private final ArtistService artistService;
    private final AlbumService albumService;
    private final iTunesLibraryService iTunesLibraryService;
    private final LookupRepository lookupRepository;
    private final ItunesService itunesService;
    private final AppConfigService appConfigService;
    private final TrlService trlService;
    private final PcService pcService;
    private final BillboardHot100Service billboardHot100Service;
    private final SongLinkService songLinkService;
    private final TagService tagService;
    private final DetailPlaysService detailPlaysService;
    private final DetailAssociationsService detailAssociationsService;
    private final DetailChartHistoryService detailChartHistoryService;

    public SongController(SongService songService, ChartService chartService, ArtistService artistService,
                         AlbumService albumService, iTunesLibraryService iTunesLibraryService, LookupRepository lookupRepository,
                         AppConfigService appConfigService,
                         ItunesService itunesService, TrlService trlService, PcService pcService,
                         BillboardHot100Service billboardHot100Service, SongLinkService songLinkService,
                         TagService tagService, DetailPlaysService detailPlaysService,
                         DetailAssociationsService detailAssociationsService,
                         DetailChartHistoryService detailChartHistoryService) {
        this.detailAssociationsService = detailAssociationsService;
        this.detailChartHistoryService = detailChartHistoryService;
        this.songService = songService;
        this.chartService = chartService;
        this.artistService = artistService;
        this.albumService = albumService;
        this.iTunesLibraryService = iTunesLibraryService;
        this.lookupRepository = lookupRepository;
        this.appConfigService = appConfigService;
        this.itunesService = itunesService;
        this.trlService = trlService;
        this.pcService = pcService;
        this.billboardHot100Service = billboardHot100Service;
        this.songLinkService = songLinkService;
        this.tagService = tagService;
        this.detailPlaysService = detailPlaysService;
    }
    
    @InitBinder
    public void initBinder(WebDataBinder binder) {
        binder.registerCustomEditor(Date.class, new java.beans.PropertyEditorSupport() {
            private final java.text.SimpleDateFormat displayFormat = new java.text.SimpleDateFormat("dd MMM yyyy");
            private final java.text.SimpleDateFormat inputFormat = new java.text.SimpleDateFormat("dd/MM/yyyy");
            
            @Override
            public void setAsText(String text) {
                if (text == null || text.trim().isEmpty()) {
                    setValue(null);
                } else {
                    try {
                        // Try input format first (dd/MM/yyyy)
                        java.util.Date parsed = inputFormat.parse(text);
                        setValue(new Date(parsed.getTime()));
                    } catch (Exception e) {
                        try {
                            // Fallback to display format (dd MMM yyyy)
                            java.util.Date parsed = displayFormat.parse(text);
                            setValue(new Date(parsed.getTime()));
                        } catch (Exception e2) {
                            // Last resort: try yyyy-MM-dd format
                            try {
                                setValue(Date.valueOf(text));
                            } catch (Exception ex) {
                                System.err.println("Failed to parse date: " + text);
                                setValue(null);
                            }
                        }
                    }
                }
            }
            
            @Override
            public String getAsText() {
                Date value = (Date) getValue();
                return value != null ? displayFormat.format(value) : "";
            }
        });
    }
    
    @GetMapping
    public String listSongs(
            @RequestParam(required = false) String q,
            @RequestParam(required = false) List<Integer> artist,
            @RequestParam(required = false) String artistMode,
            @RequestParam(required = false) List<Integer> featuredArtist,
            @RequestParam(required = false) String album,
            @RequestParam(required = false) List<Integer> genre,
            @RequestParam(required = false) String genreMode,
            @RequestParam(required = false) List<Integer> subgenre,
            @RequestParam(required = false) String subgenreMode,
            @RequestParam(required = false) List<Integer> language,
            @RequestParam(required = false) String languageMode,
            @RequestParam(required = false) List<Integer> gender,
            @RequestParam(required = false) String genderMode,
            @RequestParam(required = false) List<Integer> ethnicity,
            @RequestParam(required = false) String ethnicityMode,
            @RequestParam(required = false) List<String> country,
            @RequestParam(required = false) String countryMode,
            @RequestParam(required = false) List<Integer> tag,
            @RequestParam(required = false) String tagMode,
            @RequestParam(required = false) List<String> account,
            @RequestParam(required = false) String accountMode,
            @RequestParam(required = false) Integer ageMin,
            @RequestParam(required = false) Integer ageMax,
            @RequestParam(required = false) String ageMode,
            @RequestParam(required = false) Integer ageAtReleaseMin,
            @RequestParam(required = false) Integer ageAtReleaseMax,
            @RequestParam(required = false) String birthDate,
            @RequestParam(required = false) String birthDateFrom,
            @RequestParam(required = false) String birthDateTo,
            @RequestParam(required = false) String birthDateMode,
            @RequestParam(required = false) String deathDate,
            @RequestParam(required = false) String deathDateFrom,
            @RequestParam(required = false) String deathDateTo,
            @RequestParam(required = false) String deathDateMode,
            @RequestParam(required = false) String releaseDate,
            @RequestParam(required = false) String releaseDateFrom,
            @RequestParam(required = false) String releaseDateTo,
            @RequestParam(required = false) String releaseDateMode,
            @RequestParam(required = false) String firstListenedDate,
            @RequestParam(required = false) String firstListenedDateFrom,
            @RequestParam(required = false) String firstListenedDateTo,
            @RequestParam(required = false) String firstListenedDateMode,
            @RequestParam(required = false) String lastListenedDate,
            @RequestParam(required = false) String lastListenedDateFrom,
            @RequestParam(required = false) String lastListenedDateTo,
            @RequestParam(required = false) String lastListenedDateMode,
            @RequestParam(required = false) String listenedDateFrom,
            @RequestParam(required = false) String listenedDateTo,
            @RequestParam(required = false) String organized,
            @RequestParam(required = false) Integer imageCountMin,
            @RequestParam(required = false) Integer imageCountMax,
            @RequestParam(required = false) String hasFeaturedArtists,
            @RequestParam(required = false) String isBand,
            @RequestParam(required = false) String isSingle,
            @RequestParam(required = false) String inItunes,
            @RequestParam(required = false) Integer playCountMin,
            @RequestParam(required = false) Integer playCountMax,
            @RequestParam(required = false) Integer trackNumber,
            @RequestParam(required = false) String trackNumberMode,
            @RequestParam(required = false) Integer lengthMin,
            @RequestParam(required = false) Integer lengthMax,
            @RequestParam(required = false) String lengthMode,
            @RequestParam(required = false) Integer weeklyChartPeak,
            @RequestParam(required = false) String weeklyChartPeakMode,
            @RequestParam(required = false) Integer weeklyChartWeeks,
            @RequestParam(required = false) Integer weeklyChartPeakWeeks,
            @RequestParam(required = false) String weeklyChartPeakWeeksMode,
            @RequestParam(required = false) String weeklyChartDateFrom,
            @RequestParam(required = false) String weeklyChartDateTo,
            @RequestParam(required = false) String weeklyChartSeason,
            @RequestParam(required = false) Integer trlPeak,
            @RequestParam(required = false) String trlPeakMode,
            @RequestParam(required = false) Integer trlDays,
            @RequestParam(required = false) Integer trlDaysAtPeak,
            @RequestParam(required = false) String trlDaysAtPeakMode,
            @RequestParam(required = false) String trlDateFrom,
            @RequestParam(required = false) String trlDateTo,
            @RequestParam(required = false) Integer vatosCuntdownPeak,
            @RequestParam(required = false) String vatosCuntdownPeakMode,
            @RequestParam(required = false) Integer vatosCuntdownDays,
            @RequestParam(required = false) Integer vatosCuntdownDaysAtPeak,
            @RequestParam(required = false) String vatosCuntdownDaysAtPeakMode,
            @RequestParam(required = false) String vatosCuntdownDateFrom,
            @RequestParam(required = false) String vatosCuntdownDateTo,
            @RequestParam(required = false) Integer billboardPeak,
            @RequestParam(required = false) String billboardPeakMode,
            @RequestParam(required = false) Integer billboardWeeks,
            @RequestParam(required = false) Integer billboardWeeksAtPeak,
            @RequestParam(required = false) String billboardWeeksAtPeakMode,
            @RequestParam(required = false) String billboardDateFrom,
            @RequestParam(required = false) String billboardDateTo,
            @RequestParam(required = false) Integer seasonalChartPeak,
            @RequestParam(required = false) Integer seasonalChartSeasons,
            @RequestParam(required = false) String seasonalChartDateFrom,
            @RequestParam(required = false) String seasonalChartDateTo,
            @RequestParam(required = false) String seasonalChartSeason,
            @RequestParam(required = false) Integer yearlyChartPeak,
            @RequestParam(required = false) Integer yearlyChartYears,
            @RequestParam(required = false) String yearlyChartDateFrom,
            @RequestParam(required = false) String yearlyChartDateTo,
            @RequestParam(defaultValue = "plays") String sortby,
            @RequestParam(defaultValue = "desc") String sortdir,
            @RequestParam(required = false) String sortby2,
            @RequestParam(required = false) String sortdir2,
            @RequestParam(required = false) String sortby3,
            @RequestParam(required = false) String sortdir3,
            @RequestParam(required = false) Integer randomSeed,
            HttpServletRequest request,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(required = false) Integer perpage,
            @RequestParam(defaultValue = "false") boolean includeExtendedStats,
            @RequestParam(required = false) Integer top,
            @RequestParam(defaultValue = "false") boolean lazyCard,
            Model model) {
        
        // Convert date formats from dd/mm/yyyy to yyyy-MM-dd for database queries
        String releaseDateConverted = DateFormatUtils.convertToIsoFormat(releaseDate);
        String releaseDateFromConverted = DateFormatUtils.convertToIsoFormat(releaseDateFrom);
        String releaseDateToConverted = DateFormatUtils.convertToIsoFormat(releaseDateTo);
        String firstListenedDateConverted = DateFormatUtils.convertToIsoFormat(firstListenedDate);
        String firstListenedDateFromConverted = DateFormatUtils.convertToIsoFormat(firstListenedDateFrom);
        String firstListenedDateToConverted = DateFormatUtils.convertToIsoFormat(firstListenedDateTo);
        String lastListenedDateConverted = DateFormatUtils.convertToIsoFormat(lastListenedDate);
        String lastListenedDateFromConverted = DateFormatUtils.convertToIsoFormat(lastListenedDateFrom);
        String lastListenedDateToConverted = DateFormatUtils.convertToIsoFormat(lastListenedDateTo);
        String listenedDateFromConverted = DateFormatUtils.convertToIsoFormat(listenedDateFrom);
        String listenedDateToConverted = DateFormatUtils.convertToIsoFormat(listenedDateTo);
        String birthDateConverted = DateFormatUtils.convertToIsoFormat(birthDate);
        String birthDateFromConverted = DateFormatUtils.convertToIsoFormat(birthDateFrom);
        String birthDateToConverted = DateFormatUtils.convertToIsoFormat(birthDateTo);
        String deathDateConverted = DateFormatUtils.convertToIsoFormat(deathDate);
        String deathDateFromConverted = DateFormatUtils.convertToIsoFormat(deathDateFrom);
        String deathDateToConverted = DateFormatUtils.convertToIsoFormat(deathDateTo);
        String weeklyChartDateFromConverted = DateFormatUtils.convertToIsoFormat(weeklyChartDateFrom);
        String weeklyChartDateToConverted = DateFormatUtils.convertToIsoFormat(weeklyChartDateTo);
        String trlDateFromConverted = DateFormatUtils.convertToIsoFormat(trlDateFrom);
        String trlDateToConverted = DateFormatUtils.convertToIsoFormat(trlDateTo);
        String vatosCuntdownDateFromConverted = DateFormatUtils.convertToIsoFormat(vatosCuntdownDateFrom);
        String vatosCuntdownDateToConverted = DateFormatUtils.convertToIsoFormat(vatosCuntdownDateTo);
        String billboardDateFromConverted = DateFormatUtils.convertToIsoFormat(billboardDateFrom);
        String billboardDateToConverted = DateFormatUtils.convertToIsoFormat(billboardDateTo);
        String seasonalChartDateFromConverted = DateFormatUtils.convertToIsoFormat(seasonalChartDateFrom);
        String seasonalChartDateToConverted = DateFormatUtils.convertToIsoFormat(seasonalChartDateTo);
        String yearlyChartDateFromConverted = DateFormatUtils.convertToIsoFormat(yearlyChartDateFrom);
        String yearlyChartDateToConverted = DateFormatUtils.convertToIsoFormat(yearlyChartDateTo);
        int effectivePerPage = lazyCard ? 1
                : appConfigService.normalizePageSize(perpage, appConfigService.getSongsListPageSize());
        List<Integer> artistFilter = ArtistFilterMode.encode(artist, artistMode);
        
        // Pre-compute iTunes song IDs once for all 3 queries (getSongs, countSongs, countSongBreakdowns)
        String itunesIdsJson = songService.getItunesSongIdsJson(inItunes);
        
        // Get filtered and sorted songs
        Integer limitTop = CatalogLimit.normalize(top);
        CatalogLimit.PageFetcher<SongCardDTO> fetchSongs = (pageIndex, size, extended) -> songService.getSongs(
                q, artistFilter, featuredArtist, album, genre, genreMode,
                subgenre, subgenreMode, language, languageMode, gender, genderMode,
                ethnicity, ethnicityMode, country, countryMode, tag, tagMode, account, accountMode,
                releaseDateConverted, releaseDateFromConverted, releaseDateToConverted, releaseDateMode,
                firstListenedDateConverted, firstListenedDateFromConverted, firstListenedDateToConverted, firstListenedDateMode,
                lastListenedDateConverted, lastListenedDateFromConverted, lastListenedDateToConverted, lastListenedDateMode,
                listenedDateFromConverted, listenedDateToConverted,
                organized, imageCountMin, imageCountMax, hasFeaturedArtists, isBand, isSingle,
                ageMin, ageMax, ageMode, ageAtReleaseMin, ageAtReleaseMax,
                birthDateConverted, birthDateFromConverted, birthDateToConverted, birthDateMode,
                deathDateConverted, deathDateFromConverted, deathDateToConverted, deathDateMode,
                itunesIdsJson, inItunes,
                playCountMin, playCountMax,
                trackNumber, trackNumberMode,
                lengthMin, lengthMax, lengthMode,
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartPeakWeeks, weeklyChartPeakWeeksMode,
                weeklyChartDateFromConverted, weeklyChartDateToConverted, weeklyChartSeason,
                trlPeak, trlPeakMode, trlDays, trlDaysAtPeak, trlDaysAtPeakMode,
                trlDateFromConverted, trlDateToConverted,
                vatosCuntdownPeak, vatosCuntdownPeakMode, vatosCuntdownDays, vatosCuntdownDaysAtPeak, vatosCuntdownDaysAtPeakMode,
                vatosCuntdownDateFromConverted, vatosCuntdownDateToConverted,
                billboardPeak, billboardPeakMode, billboardWeeks, billboardWeeksAtPeak, billboardWeeksAtPeakMode,
                billboardDateFromConverted, billboardDateToConverted,
                seasonalChartPeak, seasonalChartSeasons,
                seasonalChartDateFromConverted, seasonalChartDateToConverted, seasonalChartSeason,
                yearlyChartPeak, yearlyChartYears,
                yearlyChartDateFromConverted, yearlyChartDateToConverted,
                sortby, sortdir, sortby2, sortdir2, sortby3, sortdir3, randomSeed, pageIndex, size,
                extended
        );
        List<SongCardDTO> songs = CatalogLimit.trimPage(fetchSongs.fetch(page, effectivePerPage, includeExtendedStats), page, effectivePerPage, limitTop);
        
        // Get total count for pagination
        long totalCount = lazyCard ? songs.size() : songService.countSongs(q, artistFilter, featuredArtist, album,
                genre, genreMode, subgenre, subgenreMode, language, languageMode,
                gender, genderMode, ethnicity, ethnicityMode, country, countryMode, tag, tagMode, account, accountMode,
                releaseDateConverted, releaseDateFromConverted, releaseDateToConverted, releaseDateMode,
                firstListenedDateConverted, firstListenedDateFromConverted, firstListenedDateToConverted, firstListenedDateMode,
                lastListenedDateConverted, lastListenedDateFromConverted, lastListenedDateToConverted, lastListenedDateMode,
                listenedDateFromConverted, listenedDateToConverted,
                organized, imageCountMin, imageCountMax, hasFeaturedArtists, isBand, isSingle,
                ageMin, ageMax, ageMode, ageAtReleaseMin, ageAtReleaseMax,
                birthDateConverted, birthDateFromConverted, birthDateToConverted, birthDateMode,
                deathDateConverted, deathDateFromConverted, deathDateToConverted, deathDateMode,
                itunesIdsJson, inItunes,
                playCountMin, playCountMax,
                trackNumber, trackNumberMode,
                lengthMin, lengthMax, lengthMode,
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartPeakWeeks, weeklyChartPeakWeeksMode,
                weeklyChartDateFromConverted, weeklyChartDateToConverted, weeklyChartSeason,
                trlPeak, trlPeakMode, trlDays, trlDaysAtPeak, trlDaysAtPeakMode,
                trlDateFromConverted, trlDateToConverted,
                vatosCuntdownPeak, vatosCuntdownPeakMode, vatosCuntdownDays, vatosCuntdownDaysAtPeak, vatosCuntdownDaysAtPeakMode,
                vatosCuntdownDateFromConverted, vatosCuntdownDateToConverted,
                billboardPeak, billboardPeakMode, billboardWeeks, billboardWeeksAtPeak, billboardWeeksAtPeakMode,
                billboardDateFromConverted, billboardDateToConverted,
                seasonalChartPeak, seasonalChartSeasons,
                seasonalChartDateFromConverted, seasonalChartDateToConverted, seasonalChartSeason,
                yearlyChartPeak, yearlyChartYears,
                yearlyChartDateFromConverted, yearlyChartDateToConverted);
        long filteredCount = totalCount;
        totalCount = CatalogLimit.capTotal(totalCount, limitTop);
        int totalPages = (int) Math.ceil((double) totalCount / effectivePerPage);
        
        // Gender, genre, ethnicity, language and country tiles for the filtered dataset
        CatalogBreakdownCounts breakdownCounts = lazyCard ? CatalogBreakdownCounts.empty()
                : CatalogLimit.cuts(limitTop, filteredCount) ? CatalogLimit.countBreakdowns(fetchSongs.fetch(0, limitTop, false),
                        SongCardDTO::getGenderId, SongCardDTO::getGenreId, SongCardDTO::getEthnicityId, SongCardDTO::getLanguageId, SongCardDTO::getCountry)
                : songService.countSongBreakdowns(q, artistFilter, featuredArtist, album,
                genre, genreMode, subgenre, subgenreMode, language, languageMode,
                gender, genderMode, ethnicity, ethnicityMode, country, countryMode, tag, tagMode, account, accountMode,
                releaseDateConverted, releaseDateFromConverted, releaseDateToConverted, releaseDateMode,
                firstListenedDateConverted, firstListenedDateFromConverted, firstListenedDateToConverted, firstListenedDateMode,
                lastListenedDateConverted, lastListenedDateFromConverted, lastListenedDateToConverted, lastListenedDateMode,
                listenedDateFromConverted, listenedDateToConverted,
                organized, imageCountMin, imageCountMax, hasFeaturedArtists, isBand, isSingle,
                ageMin, ageMax, ageMode, ageAtReleaseMin, ageAtReleaseMax,
                birthDateConverted, birthDateFromConverted, birthDateToConverted, birthDateMode,
                deathDateConverted, deathDateFromConverted, deathDateToConverted, deathDateMode,
                itunesIdsJson, inItunes,
                playCountMin, playCountMax,
                trackNumber, trackNumberMode,
                lengthMin, lengthMax, lengthMode,
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartPeakWeeks, weeklyChartPeakWeeksMode,
                weeklyChartDateFromConverted, weeklyChartDateToConverted, weeklyChartSeason,
                trlPeak, trlPeakMode, trlDays, trlDaysAtPeak, trlDaysAtPeakMode,
                trlDateFromConverted, trlDateToConverted,
                vatosCuntdownPeak, vatosCuntdownPeakMode, vatosCuntdownDays, vatosCuntdownDaysAtPeak, vatosCuntdownDaysAtPeakMode,
                vatosCuntdownDateFromConverted, vatosCuntdownDateToConverted,
                billboardPeak, billboardPeakMode, billboardWeeks, billboardWeeksAtPeak, billboardWeeksAtPeakMode,
                billboardDateFromConverted, billboardDateToConverted,
                seasonalChartPeak, seasonalChartSeasons,
                seasonalChartDateFromConverted, seasonalChartDateToConverted, seasonalChartSeason,
                yearlyChartPeak, yearlyChartYears,
                yearlyChartDateFromConverted, yearlyChartDateToConverted);
        
        // Add data to model
        model.addAttribute("currentSection", "songs");
        model.addAttribute("songs", songs);
        // Ranks are shown in the More panel, which loads one card at a time (lazyCard), so only rank that card
        model.addAttribute("songRankings", lazyCard && !songs.isEmpty()
                ? java.util.Map.of(songs.getFirst().getId(), songService.getAllSongRankings(songs.getFirst().getId()))
                : java.util.Collections.emptyMap());
        model.addAttribute("listTop", limitTop);
        model.addAttribute("breakdowns", BreakdownDTO.forCatalog(breakdownCounts, lookupRepository.getAllGenders(),
                lookupRepository.getAllGenres(), lookupRepository.getAllEthnicities(), lookupRepository.getAllLanguages()));
        model.addAttribute("currentPage", page);
        model.addAttribute("totalPages", totalPages);
        model.addAttribute("totalCount", totalCount);
        model.addAttribute("perPage", effectivePerPage);
        model.addAttribute("startIndex", (page * effectivePerPage) + 1);
        model.addAttribute("endIndex", Math.min((page + 1) * effectivePerPage, totalCount));
        
        // Add filter values to maintain state
        model.addAttribute("searchQuery", q);
        model.addAttribute("selectedArtist", artist);
        model.addAttribute("artistMode", "excludes".equalsIgnoreCase(artistMode) ? "excludes" : "includes");
        List<Map<String, Object>> artistDetails = (artist != null && !artist.isEmpty()) ?
            artistService.getArtistDetailsForIds(artist) : List.of();
        model.addAttribute("selectedArtistDetails", artistDetails);
        model.addAttribute("selectedFeaturedArtist", featuredArtist);
        List<Map<String, Object>> featuredArtistDetails = (featuredArtist != null && !featuredArtist.isEmpty()) ?
            artistService.getArtistDetailsForIds(featuredArtist) : List.of();
        model.addAttribute("selectedFeaturedArtistDetails", featuredArtistDetails);
        model.addAttribute("selectedAlbum", album);
        model.addAttribute("selectedGenres", genre);
        model.addAttribute("genreMode", genreMode != null ? genreMode : "includes");
        model.addAttribute("selectedSubgenres", subgenre);
        model.addAttribute("subgenreMode", subgenreMode != null ? subgenreMode : "includes");
        model.addAttribute("selectedLanguages", language);
        model.addAttribute("languageMode", languageMode != null ? languageMode : "includes");
        model.addAttribute("selectedGenders", gender);
        model.addAttribute("genderMode", genderMode != null ? genderMode : "includes");
        model.addAttribute("selectedEthnicities", ethnicity);
        model.addAttribute("ethnicityMode", ethnicityMode != null ? ethnicityMode : "includes");
        model.addAttribute("selectedCountries", country);
        model.addAttribute("countryMode", countryMode != null ? countryMode : "includes");
        model.addAttribute("selectedTags", tag);
        model.addAttribute("tagMode", tagMode != null ? tagMode : "includes");
        model.addAttribute("selectedAccounts", account);
        model.addAttribute("accountMode", accountMode != null ? accountMode : "includes");
        model.addAttribute("ageMin", ageMin);
        model.addAttribute("ageMax", ageMax);
        model.addAttribute("ageMode", ageMode);
        model.addAttribute("ageAtReleaseMin", ageAtReleaseMin);
        model.addAttribute("ageAtReleaseMax", ageAtReleaseMax);
        model.addAttribute("birthDate", birthDate);
        model.addAttribute("birthDateFrom", birthDateFrom);
        model.addAttribute("birthDateTo", birthDateTo);
        model.addAttribute("birthDateMode", birthDateMode);
        model.addAttribute("birthDateFormatted", DateFormatUtils.convertToDisplayFormat(birthDate));
        model.addAttribute("birthDateFromFormatted", DateFormatUtils.convertToDisplayFormat(birthDateFrom));
        model.addAttribute("birthDateToFormatted", DateFormatUtils.convertToDisplayFormat(birthDateTo));
        model.addAttribute("deathDate", deathDate);
        model.addAttribute("deathDateFrom", deathDateFrom);
        model.addAttribute("deathDateTo", deathDateTo);
        model.addAttribute("deathDateMode", deathDateMode);
        model.addAttribute("deathDateFormatted", DateFormatUtils.convertToDisplayFormat(deathDate));
        model.addAttribute("deathDateFromFormatted", DateFormatUtils.convertToDisplayFormat(deathDateFrom));
        model.addAttribute("deathDateToFormatted", DateFormatUtils.convertToDisplayFormat(deathDateTo));
        model.addAttribute("selectedOrganized", organized);
        model.addAttribute("imageCountMin", imageCountMin);
        model.addAttribute("imageCountMax", imageCountMax);
        model.addAttribute("selectedHasFeaturedArtists", hasFeaturedArtists);
        model.addAttribute("selectedIsBand", isBand);
        model.addAttribute("selectedIsSingle", isSingle);
        model.addAttribute("selectedInItunes", inItunes);
        model.addAttribute("playCountMin", playCountMin);
        model.addAttribute("playCountMax", playCountMax);
        model.addAttribute("trackNumber", trackNumber);
        model.addAttribute("trackNumberMode", trackNumberMode != null ? trackNumberMode : "exact");
        model.addAttribute("lengthMin", lengthMin);
        model.addAttribute("lengthMax", lengthMax);
        model.addAttribute("lengthMode", lengthMode != null ? lengthMode : "range");
        
        // Chart filter attributes
        model.addAttribute("weeklyChartPeak", weeklyChartPeak);
        model.addAttribute("weeklyChartPeakMode", weeklyChartPeakMode != null ? weeklyChartPeakMode : "top");
        model.addAttribute("weeklyChartWeeks", weeklyChartWeeks);
        model.addAttribute("weeklyChartPeakWeeks", weeklyChartPeakWeeks);
        model.addAttribute("weeklyChartPeakWeeksMode", weeklyChartPeakWeeksMode != null ? weeklyChartPeakWeeksMode : "gte");
        model.addAttribute("weeklyChartDateFrom", weeklyChartDateFrom);
        model.addAttribute("weeklyChartDateTo", weeklyChartDateTo);
        model.addAttribute("weeklyChartSeason", weeklyChartSeason);
        model.addAttribute("trlPeak", trlPeak);
        model.addAttribute("trlPeakMode", trlPeakMode != null ? trlPeakMode : "top");
        model.addAttribute("trlDays", trlDays);
        model.addAttribute("trlDaysAtPeak", trlDaysAtPeak);
        model.addAttribute("trlDaysAtPeakMode", trlDaysAtPeakMode != null ? trlDaysAtPeakMode : "gte");
        model.addAttribute("trlDateFrom", trlDateFrom);
        model.addAttribute("trlDateTo", trlDateTo);
        model.addAttribute("vatosCuntdownPeak", vatosCuntdownPeak);
        model.addAttribute("vatosCuntdownPeakMode", vatosCuntdownPeakMode != null ? vatosCuntdownPeakMode : "top");
        model.addAttribute("vatosCuntdownDays", vatosCuntdownDays);
        model.addAttribute("vatosCuntdownDaysAtPeak", vatosCuntdownDaysAtPeak);
        model.addAttribute("vatosCuntdownDaysAtPeakMode", vatosCuntdownDaysAtPeakMode != null ? vatosCuntdownDaysAtPeakMode : "gte");
        model.addAttribute("vatosCuntdownDateFrom", vatosCuntdownDateFrom);
        model.addAttribute("vatosCuntdownDateTo", vatosCuntdownDateTo);
        model.addAttribute("billboardPeak", billboardPeak);
        model.addAttribute("billboardPeakMode", billboardPeakMode != null ? billboardPeakMode : "top");
        model.addAttribute("billboardWeeks", billboardWeeks);
        model.addAttribute("billboardWeeksAtPeak", billboardWeeksAtPeak);
        model.addAttribute("billboardWeeksAtPeakMode", billboardWeeksAtPeakMode != null ? billboardWeeksAtPeakMode : "gte");
        model.addAttribute("billboardDateFrom", billboardDateFrom);
        model.addAttribute("billboardDateTo", billboardDateTo);
        model.addAttribute("seasonalChartPeak", seasonalChartPeak);
        model.addAttribute("seasonalChartSeasons", seasonalChartSeasons);
        model.addAttribute("seasonalChartDateFrom", seasonalChartDateFrom);
        model.addAttribute("seasonalChartDateTo", seasonalChartDateTo);
        model.addAttribute("seasonalChartSeason", seasonalChartSeason);
        model.addAttribute("yearlyChartPeak", yearlyChartPeak);
        model.addAttribute("yearlyChartYears", yearlyChartYears);
        model.addAttribute("yearlyChartDateFrom", yearlyChartDateFrom);
        model.addAttribute("yearlyChartDateTo", yearlyChartDateTo);
        
        model.addAttribute("releaseDate", releaseDate);
        model.addAttribute("releaseDateFrom", releaseDateFrom);
        model.addAttribute("releaseDateTo", releaseDateTo);
        model.addAttribute("releaseDateMode", releaseDateMode != null ? releaseDateMode : "exact");
        // Add formatted dates for display
        model.addAttribute("releaseDateFormatted", DateFormatUtils.formatIsoDateForDisplay(releaseDate));
        model.addAttribute("releaseDateFromFormatted", DateFormatUtils.formatIsoDateForDisplay(releaseDateFrom));
        model.addAttribute("releaseDateToFormatted", DateFormatUtils.formatIsoDateForDisplay(releaseDateTo));
        
        // First listened date filter attributes
        model.addAttribute("firstListenedDate", firstListenedDate);
        model.addAttribute("firstListenedDateFrom", firstListenedDateFrom);
        model.addAttribute("firstListenedDateTo", firstListenedDateTo);
        model.addAttribute("firstListenedDateMode", firstListenedDateMode != null ? firstListenedDateMode : "exact");
        model.addAttribute("firstListenedDateFormatted", DateFormatUtils.formatIsoDateForDisplay(firstListenedDate));
        model.addAttribute("firstListenedDateFromFormatted", DateFormatUtils.formatIsoDateForDisplay(firstListenedDateFrom));
        model.addAttribute("firstListenedDateToFormatted", DateFormatUtils.formatIsoDateForDisplay(firstListenedDateTo));
        
        // Last listened date filter attributes
        model.addAttribute("lastListenedDate", lastListenedDate);
        model.addAttribute("lastListenedDateFrom", lastListenedDateFrom);
        model.addAttribute("lastListenedDateTo", lastListenedDateTo);
        model.addAttribute("lastListenedDateMode", lastListenedDateMode != null ? lastListenedDateMode : "exact");
        model.addAttribute("lastListenedDateFormatted", DateFormatUtils.formatIsoDateForDisplay(lastListenedDate));
        model.addAttribute("lastListenedDateFromFormatted", DateFormatUtils.formatIsoDateForDisplay(lastListenedDateFrom));
        model.addAttribute("lastListenedDateToFormatted", DateFormatUtils.formatIsoDateForDisplay(lastListenedDateTo));
        
        // Listened date filter attributes (filters by actual play date)
        model.addAttribute("listenedDateFrom", listenedDateFrom);
        // Lists opened from a timeframe or year after the legacy account stopped leave Primary / Legacy out
        model.addAttribute("showLegacy", library.util.LegacyPlays.worthShowingFrom(listenedDateFrom));
        model.addAttribute("listenedDateTo", listenedDateTo);
        model.addAttribute("listenedDateFromFormatted", DateFormatUtils.formatIsoDateForDisplay(listenedDateFrom));
        model.addAttribute("listenedDateToFormatted", DateFormatUtils.formatIsoDateForDisplay(listenedDateTo));
        
        model.addAttribute("sortBy", sortby);
        model.addAttribute("sortDir", sortdir);
        model.addAttribute("sortBy2", sortby2);
        model.addAttribute("sortDir2", sortdir2 != null ? sortdir2 : "asc");
        model.addAttribute("sortDir2Param", sortby2 != null && !sortby2.isBlank() ? (sortdir2 != null ? sortdir2 : "asc") : null);
        model.addAttribute("sortBy3", sortby3);
        model.addAttribute("sortDir3", sortdir3 != null ? sortdir3 : "asc");
        model.addAttribute("sortDir3Param", sortby3 != null && !sortby3.isBlank() ? (sortdir3 != null ? sortdir3 : "asc") : null);
        model.addAttribute("defaultSortBy", "plays");
        model.addAttribute("hasActiveFilters", hasActiveFilters(request));
        
        // Add filter options
        model.addAttribute("genres", songService.getGenres());
        model.addAttribute("subgenres", songService.getSubGenres());
        model.addAttribute("languages", songService.getLanguages());
        model.addAttribute("genders", songService.getGenders());
        model.addAttribute("ethnicities", songService.getEthnicities());
        model.addAttribute("countries", songService.getCountries());
        model.addAttribute("tags", tagService.getAllTags());
        
        return "songs/list";
    }

    private boolean hasActiveFilters(HttpServletRequest request) {
        return request.getParameterMap().entrySet().stream().anyMatch(entry -> {
            String key = entry.getKey();
            if (java.util.Set.of("sortby", "sortdir", "sortby2", "sortdir2", "sortby3", "sortdir3", "randomSeed", "page", "perpage", "view", "tab").contains(key)) {
                return false;
            }
            return java.util.Arrays.stream(entry.getValue()).anyMatch(value -> value != null && !value.isBlank());
        });
    }
    @GetMapping("/api")
    @ResponseBody
    public Map<String, Object> listSongsApi(
            @RequestParam(required = false) String q,
            @RequestParam(required = false) List<Integer> artist,
            @RequestParam(required = false) String artistMode,
            @RequestParam(required = false) List<Integer> featuredArtist,
            @RequestParam(required = false) String album,
            @RequestParam(required = false) List<Integer> genre,
            @RequestParam(required = false) String genreMode,
            @RequestParam(required = false) List<Integer> subgenre,
            @RequestParam(required = false) String subgenreMode,
            @RequestParam(required = false) List<Integer> language,
            @RequestParam(required = false) String languageMode,
            @RequestParam(required = false) List<Integer> gender,
            @RequestParam(required = false) String genderMode,
            @RequestParam(required = false) List<Integer> ethnicity,
            @RequestParam(required = false) String ethnicityMode,
            @RequestParam(required = false) List<String> country,
            @RequestParam(required = false) String countryMode,
            @RequestParam(required = false) List<Integer> tag,
            @RequestParam(required = false) String tagMode,
            @RequestParam(required = false) List<String> account,
            @RequestParam(required = false) String accountMode,
            @RequestParam(required = false) Integer ageMin,
            @RequestParam(required = false) Integer ageMax,
            @RequestParam(required = false) String ageMode,
            @RequestParam(required = false) Integer ageAtReleaseMin,
            @RequestParam(required = false) Integer ageAtReleaseMax,
            @RequestParam(required = false) String birthDate,
            @RequestParam(required = false) String birthDateFrom,
            @RequestParam(required = false) String birthDateTo,
            @RequestParam(required = false) String birthDateMode,
            @RequestParam(required = false) String deathDate,
            @RequestParam(required = false) String deathDateFrom,
            @RequestParam(required = false) String deathDateTo,
            @RequestParam(required = false) String deathDateMode,
            @RequestParam(required = false) String releaseDate,
            @RequestParam(required = false) String releaseDateFrom,
            @RequestParam(required = false) String releaseDateTo,
            @RequestParam(required = false) String releaseDateMode,
            @RequestParam(required = false) String firstListenedDate,
            @RequestParam(required = false) String firstListenedDateFrom,
            @RequestParam(required = false) String firstListenedDateTo,
            @RequestParam(required = false) String firstListenedDateMode,
            @RequestParam(required = false) String lastListenedDate,
            @RequestParam(required = false) String lastListenedDateFrom,
            @RequestParam(required = false) String lastListenedDateTo,
            @RequestParam(required = false) String lastListenedDateMode,
            @RequestParam(required = false) String listenedDateFrom,
            @RequestParam(required = false) String listenedDateTo,
            @RequestParam(required = false) String organized,
            @RequestParam(required = false) Integer imageCountMin,
            @RequestParam(required = false) Integer imageCountMax,
            @RequestParam(required = false) String hasFeaturedArtists,
            @RequestParam(required = false) String isBand,
            @RequestParam(required = false) String isSingle,
            @RequestParam(required = false) String inItunes,
            @RequestParam(required = false) Integer playCountMin,
            @RequestParam(required = false) Integer playCountMax,
            @RequestParam(required = false) Integer trackNumber,
            @RequestParam(required = false) String trackNumberMode,
            @RequestParam(required = false) Integer lengthMin,
            @RequestParam(required = false) Integer lengthMax,
            @RequestParam(required = false) String lengthMode,
            @RequestParam(required = false) Integer weeklyChartPeak,
            @RequestParam(required = false) String weeklyChartPeakMode,
            @RequestParam(required = false) Integer weeklyChartWeeks,
            @RequestParam(required = false) Integer weeklyChartPeakWeeks,
            @RequestParam(required = false) String weeklyChartPeakWeeksMode,
            @RequestParam(required = false) String weeklyChartDateFrom,
            @RequestParam(required = false) String weeklyChartDateTo,
            @RequestParam(required = false) String weeklyChartSeason,
            @RequestParam(required = false) Integer trlPeak,
            @RequestParam(required = false) String trlPeakMode,
            @RequestParam(required = false) Integer trlDays,
            @RequestParam(required = false) Integer trlDaysAtPeak,
            @RequestParam(required = false) String trlDaysAtPeakMode,
            @RequestParam(required = false) String trlDateFrom,
            @RequestParam(required = false) String trlDateTo,
            @RequestParam(required = false) Integer vatosCuntdownPeak,
            @RequestParam(required = false) String vatosCuntdownPeakMode,
            @RequestParam(required = false) Integer vatosCuntdownDays,
            @RequestParam(required = false) Integer vatosCuntdownDaysAtPeak,
            @RequestParam(required = false) String vatosCuntdownDaysAtPeakMode,
            @RequestParam(required = false) String vatosCuntdownDateFrom,
            @RequestParam(required = false) String vatosCuntdownDateTo,
            @RequestParam(required = false) Integer billboardPeak,
            @RequestParam(required = false) String billboardPeakMode,
            @RequestParam(required = false) Integer billboardWeeks,
            @RequestParam(required = false) Integer billboardWeeksAtPeak,
            @RequestParam(required = false) String billboardWeeksAtPeakMode,
            @RequestParam(required = false) String billboardDateFrom,
            @RequestParam(required = false) String billboardDateTo,
            @RequestParam(required = false) Integer seasonalChartPeak,
            @RequestParam(required = false) Integer seasonalChartSeasons,
            @RequestParam(required = false) String seasonalChartDateFrom,
            @RequestParam(required = false) String seasonalChartDateTo,
            @RequestParam(required = false) String seasonalChartSeason,
            @RequestParam(required = false) Integer yearlyChartPeak,
            @RequestParam(required = false) Integer yearlyChartYears,
            @RequestParam(required = false) String yearlyChartDateFrom,
            @RequestParam(required = false) String yearlyChartDateTo,
            @RequestParam(defaultValue = "plays") String sortby,
            @RequestParam(defaultValue = "desc") String sortdir,
            @RequestParam(required = false) String sortby2,
            @RequestParam(required = false) String sortdir2,
            @RequestParam(required = false) String sortby3,
            @RequestParam(required = false) String sortdir3,
            @RequestParam(required = false) Integer randomSeed,
            @RequestParam(defaultValue = "0") int page,
            @RequestParam(required = false) Integer perpage,
            @RequestParam(defaultValue = "false") boolean includeExtendedStats,
            @RequestParam(required = false) Integer top) {

        String releaseDateConverted = DateFormatUtils.convertToIsoFormat(releaseDate);
        String releaseDateFromConverted = DateFormatUtils.convertToIsoFormat(releaseDateFrom);
        String releaseDateToConverted = DateFormatUtils.convertToIsoFormat(releaseDateTo);
        String firstListenedDateConverted = DateFormatUtils.convertToIsoFormat(firstListenedDate);
        String firstListenedDateFromConverted = DateFormatUtils.convertToIsoFormat(firstListenedDateFrom);
        String firstListenedDateToConverted = DateFormatUtils.convertToIsoFormat(firstListenedDateTo);
        String lastListenedDateConverted = DateFormatUtils.convertToIsoFormat(lastListenedDate);
        String lastListenedDateFromConverted = DateFormatUtils.convertToIsoFormat(lastListenedDateFrom);
        String lastListenedDateToConverted = DateFormatUtils.convertToIsoFormat(lastListenedDateTo);
        String listenedDateFromConverted = DateFormatUtils.convertToIsoFormat(listenedDateFrom);
        String listenedDateToConverted = DateFormatUtils.convertToIsoFormat(listenedDateTo);
        String birthDateConverted = DateFormatUtils.convertToIsoFormat(birthDate);
        String birthDateFromConverted = DateFormatUtils.convertToIsoFormat(birthDateFrom);
        String birthDateToConverted = DateFormatUtils.convertToIsoFormat(birthDateTo);
        String deathDateConverted = DateFormatUtils.convertToIsoFormat(deathDate);
        String deathDateFromConverted = DateFormatUtils.convertToIsoFormat(deathDateFrom);
        String deathDateToConverted = DateFormatUtils.convertToIsoFormat(deathDateTo);
        String weeklyChartDateFromConverted = DateFormatUtils.convertToIsoFormat(weeklyChartDateFrom);
        String weeklyChartDateToConverted = DateFormatUtils.convertToIsoFormat(weeklyChartDateTo);
        String trlDateFromConverted = DateFormatUtils.convertToIsoFormat(trlDateFrom);
        String trlDateToConverted = DateFormatUtils.convertToIsoFormat(trlDateTo);
        String vatosCuntdownDateFromConverted = DateFormatUtils.convertToIsoFormat(vatosCuntdownDateFrom);
        String vatosCuntdownDateToConverted = DateFormatUtils.convertToIsoFormat(vatosCuntdownDateTo);
        String billboardDateFromConverted = DateFormatUtils.convertToIsoFormat(billboardDateFrom);
        String billboardDateToConverted = DateFormatUtils.convertToIsoFormat(billboardDateTo);
        String seasonalChartDateFromConverted = DateFormatUtils.convertToIsoFormat(seasonalChartDateFrom);
        String seasonalChartDateToConverted = DateFormatUtils.convertToIsoFormat(seasonalChartDateTo);
        String yearlyChartDateFromConverted = DateFormatUtils.convertToIsoFormat(yearlyChartDateFrom);
        String yearlyChartDateToConverted = DateFormatUtils.convertToIsoFormat(yearlyChartDateTo);
        int effectivePerPage = appConfigService.normalizePageSize(perpage, appConfigService.getSongsListPageSize());
        List<Integer> artistFilter = ArtistFilterMode.encode(artist, artistMode);

        String itunesIdsJson = songService.getItunesSongIdsJson(inItunes);

        List<SongCardDTO> songs = songService.getSongs(
                q, artistFilter, featuredArtist, album, genre, genreMode,
                subgenre, subgenreMode, language, languageMode, gender, genderMode,
                ethnicity, ethnicityMode, country, countryMode, tag, tagMode, account, accountMode,
                releaseDateConverted, releaseDateFromConverted, releaseDateToConverted, releaseDateMode,
                firstListenedDateConverted, firstListenedDateFromConverted, firstListenedDateToConverted, firstListenedDateMode,
                lastListenedDateConverted, lastListenedDateFromConverted, lastListenedDateToConverted, lastListenedDateMode,
                listenedDateFromConverted, listenedDateToConverted,
                organized, imageCountMin, imageCountMax, hasFeaturedArtists, isBand, isSingle,
                ageMin, ageMax, ageMode, ageAtReleaseMin, ageAtReleaseMax,
                birthDateConverted, birthDateFromConverted, birthDateToConverted, birthDateMode,
                deathDateConverted, deathDateFromConverted, deathDateToConverted, deathDateMode,
                itunesIdsJson, inItunes,
                playCountMin, playCountMax,
                trackNumber, trackNumberMode,
                lengthMin, lengthMax, lengthMode,
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartPeakWeeks, weeklyChartPeakWeeksMode,
                weeklyChartDateFromConverted, weeklyChartDateToConverted, weeklyChartSeason,
                trlPeak, trlPeakMode, trlDays, trlDaysAtPeak, trlDaysAtPeakMode,
                trlDateFromConverted, trlDateToConverted,
                vatosCuntdownPeak, vatosCuntdownPeakMode, vatosCuntdownDays, vatosCuntdownDaysAtPeak, vatosCuntdownDaysAtPeakMode,
                vatosCuntdownDateFromConverted, vatosCuntdownDateToConverted,
                billboardPeak, billboardPeakMode, billboardWeeks, billboardWeeksAtPeak, billboardWeeksAtPeakMode,
                billboardDateFromConverted, billboardDateToConverted,
                seasonalChartPeak, seasonalChartSeasons,
                seasonalChartDateFromConverted, seasonalChartDateToConverted, seasonalChartSeason,
                yearlyChartPeak, yearlyChartYears,
                yearlyChartDateFromConverted, yearlyChartDateToConverted,
                sortby, sortdir, sortby2, sortdir2, sortby3, sortdir3, randomSeed, page, effectivePerPage,
                includeExtendedStats
        );
        Integer limitTop = CatalogLimit.normalize(top);
        songs = CatalogLimit.trimPage(songs, page, effectivePerPage, limitTop);

        long totalCount = songService.countSongs(q, artistFilter, featuredArtist, album,
                genre, genreMode, subgenre, subgenreMode, language, languageMode,
                gender, genderMode, ethnicity, ethnicityMode, country, countryMode, tag, tagMode, account, accountMode,
                releaseDateConverted, releaseDateFromConverted, releaseDateToConverted, releaseDateMode,
                firstListenedDateConverted, firstListenedDateFromConverted, firstListenedDateToConverted, firstListenedDateMode,
                lastListenedDateConverted, lastListenedDateFromConverted, lastListenedDateToConverted, lastListenedDateMode,
                listenedDateFromConverted, listenedDateToConverted,
                organized, imageCountMin, imageCountMax, hasFeaturedArtists, isBand, isSingle,
                ageMin, ageMax, ageMode, ageAtReleaseMin, ageAtReleaseMax,
                birthDateConverted, birthDateFromConverted, birthDateToConverted, birthDateMode,
                deathDateConverted, deathDateFromConverted, deathDateToConverted, deathDateMode,
                itunesIdsJson, inItunes,
                playCountMin, playCountMax,
                trackNumber, trackNumberMode,
                lengthMin, lengthMax, lengthMode,
                weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartPeakWeeks, weeklyChartPeakWeeksMode,
                weeklyChartDateFromConverted, weeklyChartDateToConverted, weeklyChartSeason,
                trlPeak, trlPeakMode, trlDays, trlDaysAtPeak, trlDaysAtPeakMode,
                trlDateFromConverted, trlDateToConverted,
                vatosCuntdownPeak, vatosCuntdownPeakMode, vatosCuntdownDays, vatosCuntdownDaysAtPeak, vatosCuntdownDaysAtPeakMode,
                vatosCuntdownDateFromConverted, vatosCuntdownDateToConverted,
                billboardPeak, billboardPeakMode, billboardWeeks, billboardWeeksAtPeak, billboardWeeksAtPeakMode,
                billboardDateFromConverted, billboardDateToConverted,
                seasonalChartPeak, seasonalChartSeasons,
                seasonalChartDateFromConverted, seasonalChartDateToConverted, seasonalChartSeason,
                yearlyChartPeak, yearlyChartYears,
                yearlyChartDateFromConverted, yearlyChartDateToConverted);

        Map<String, Object> result = new HashMap<>();
        result.put("items", songs);
        result.put("totalCount", CatalogLimit.capTotal(totalCount, limitTop));
        result.put("page", page);
        result.put("perPage", effectivePerPage);
        return result;
    }
    
    /** Plays tab: the latest overall rank moves, loaded when the tab is opened (it replays the whole play history). */
    @GetMapping("/{id}/rank-moves")
    @ResponseBody
    public DetailPlaysService.RankMoves rankMoves(@PathVariable Integer id) {
        return detailPlaysService.rankMoves(DetailPlaysService.Kind.SONG, id);
    }

    @GetMapping("/{id}")
    public String viewSong(@PathVariable Integer id, 
                          @RequestParam(defaultValue = "general") String tab,
                          @RequestParam(defaultValue = "0") int playsPage,
                          Model model) {
        Optional<Song> song = songService.getSongById(id);
        
        if (song.isEmpty()) {
            return "redirect:/songs";
        }
        
        // Check if song has its own image (not falling back to album)
        boolean hasImage = songService.hasSongOwnImage(id);
        // Album cover shows by default; the song's own (single) cover is revealed on hover
        boolean showAlbumCoverOverSong = hasImage && song.get().getAlbumId() != null
                && albumService.hasAlbumImage(song.get().getAlbumId());
        // Gallery-only art: the song's cover when its album has none (or it has no album)
        boolean hasGalleryImage = !hasImage && songService.getSecondaryImageCount(id) > 0;
        
        // Get artist and album names
        String artistName = songService.getArtistName(song.get().getArtistId());
        String artistGender = songService.getArtistGender(song.get().getArtistId());
        String artistCountry = songService.getArtistCountry(song.get().getArtistId());
        String albumName = song.get().getAlbumId() != null ? 
                          songService.getAlbumName(song.get().getAlbumId()) : null;

        model.addAttribute("currentSection", "songs");
        model.addAttribute("song", song.get());
        model.addAttribute("hasImage", hasImage);
        model.addAttribute("showAlbumCoverOverSong", showAlbumCoverOverSong);
        model.addAttribute("hasGalleryImage", hasGalleryImage);
        model.addAttribute("artistName", artistName);
        model.addAttribute("artistGender", artistGender);
        model.addAttribute("artistCountry", artistCountry);
        model.addAttribute("albumName", albumName);
        List<library.dto.LinkedSongDTO> linkedSongs = songLinkService.getLinkedSongs(id);
        model.addAttribute("linkedSongs", linkedSongs);
        // Plays split across linked versions, only when the song's play counts combine them
        model.addAttribute("linkedPlaysShare", appConfigService.isCombineLinkedSongsEnabled()
                ? SongGeneralSummaries.linkedPlaysShare(linkedSongs, id) : List.of());
        
        // Artist and album entities for the profile ranks and release date
        Artist artist = artistService.findById(song.get().getArtistId());
        model.addAttribute("artist", artist);
        Album album = song.get().getAlbumId() != null ? 
                      albumService.getAlbumById(song.get().getAlbumId()).orElse(null) : null;
        model.addAttribute("album", album);
        
        // Add iTunes presence
        Song songEntity = song.get();
        songEntity.setInItunes(itunesService.songExistsInItunes(artistName, albumName, songEntity.getName()));
        model.addAttribute("song", songEntity);
        
        // Add album release date for inheritance display
        String albumReleaseDate = (album != null && album.getReleaseDateFormatted() != null) ? 
                                  album.getReleaseDateFormatted() : null;
        model.addAttribute("albumReleaseDate", albumReleaseDate);
        model.addAttribute("releaseDateSource", SongGeneralSummaries.releaseDateSource(
                songEntity.getReleaseDate() != null, album != null && album.getReleaseDate() != null));
        
        // NEW: add song play count
        model.addAttribute("songPlayCount", songService.getPlayCountForSong(id));
        model.addAttribute("songVatitoPlayCount", songService.getVatitoPlayCountForSong(id));
        int songLegacyPlays = songService.getRobertloverPlayCountForSong(id);
        model.addAttribute("songRobertloverPlayCount", songLegacyPlays);

        // Add statistics for the song
        model.addAttribute("totalListeningTime", songService.getTotalListeningTimeForSong(id));
        String songFirstListened = songService.getFirstListenedDateForSong(id);
        model.addAttribute("firstListenedDate", songFirstListened);
        // Song release date, falling back to the album's
        java.sql.Date releaseDateValue = songEntity.getReleaseDate() != null ? songEntity.getReleaseDate()
                : (album != null ? album.getReleaseDate() : null);
        java.time.LocalDate effectiveReleaseDate = releaseDateValue != null ? releaseDateValue.toLocalDate() : null;
        String heroReleaseDate = effectiveReleaseDate != null ? DateFormatUtils.formatIsoDateForDisplay(effectiveReleaseDate.toString()) : null;
        model.addAttribute("heroReleaseDate", heroReleaseDate);
        model.addAttribute("heroReleaseRecency", DateFormatUtils.recency(heroReleaseDate));
        model.addAttribute("showLegacy", library.util.LegacyPlays.worthShowing(songLegacyPlays,
                effectiveReleaseDate, DateFormatUtils.parseDisplayDate(songFirstListened)));
        model.addAttribute("lastListenedDate", songService.getLastListenedDateForSong(id));
        model.addAttribute("firstListenedRecency", DateFormatUtils.recency((String) model.getAttribute("firstListenedDate")));
        model.addAttribute("lastListenedRecency", DateFormatUtils.recency((String) model.getAttribute("lastListenedDate")));
        
        // Consistency ledger: periods with plays out of the periods since the first play; ranks load in the background
        model.addAttribute("consistencyPeriods", library.dto.ConsistencyPeriodDTO.of(
                songService.getUniqueDaysPlayedForSong(id), songService.getUniqueWeeksPlayedForSong(id),
                songService.getUniqueMonthsPlayedForSong(id), songService.getUniqueYearsPlayedForSong(id),
                songService.getFirstListenedDateAsLocalDateForSong(id)));
        model.addAttribute("consistencyRankUrl", "/songs/" + id + "/consistency");
        
        // Lookup maps for the profile and the override dropdowns
        Map<Integer, String> genres = songService.getGenres();
        Map<Integer, String> subgenres = songService.getSubGenres();
        Map<Integer, String> languages = songService.getLanguages();
        Map<Integer, String> genders = songService.getGenders();
        Map<Integer, String> ethnicities = songService.getEthnicities();
        
        model.addAttribute("genres", genres);
        model.addAttribute("subgenres", subgenres);
        model.addAttribute("languages", languages);
        model.addAttribute("genders", genders);
        model.addAttribute("ethnicities", ethnicities);
        model.addAttribute("tagOptions", tagService.getAllTagOptions());
        model.addAttribute("assignedTags", tagService.getSongTags(id));
        
        // Add effective (resolved) value names for display
        Song s = song.get();
        model.addAttribute("effectiveGenreName", s.getEffectiveGenreId() != null ? genres.get(s.getEffectiveGenreId()) : null);
        model.addAttribute("effectiveSubgenreName", s.getEffectiveSubgenreId() != null ? subgenres.get(s.getEffectiveSubgenreId()) : null);
        model.addAttribute("effectiveLanguageName", s.getEffectiveLanguageId() != null ? languages.get(s.getEffectiveLanguageId()) : null);
        model.addAttribute("effectiveGenderName", s.getEffectiveGenderId() != null ? genders.get(s.getEffectiveGenderId()) : null);
        model.addAttribute("effectiveEthnicityName", s.getEffectiveEthnicityId() != null ? ethnicities.get(s.getEffectiveEthnicityId()) : null);
        model.addAttribute("valueSources", SongGeneralSummaries.attributeSources(s));
        
        // Add inherited value names (what would be used if no song override) for dropdown "Inherit" options
        Integer inheritedGenreId = s.getAlbumGenreId() != null ? s.getAlbumGenreId() : s.getArtistGenreId();
        Integer inheritedSubgenreId = s.getAlbumSubgenreId() != null ? s.getAlbumSubgenreId() : s.getArtistSubgenreId();
        Integer inheritedLanguageId = s.getAlbumLanguageId() != null ? s.getAlbumLanguageId() : s.getArtistLanguageId();
        Integer inheritedGenderId = s.getArtistGenderId();
        Integer inheritedEthnicityId = s.getArtistEthnicityId();
        
        model.addAttribute("inheritedGenreName", inheritedGenreId != null ? genres.get(inheritedGenreId) : null);
        model.addAttribute("inheritedSubgenreName", inheritedSubgenreId != null ? subgenres.get(inheritedSubgenreId) : null);
        model.addAttribute("inheritedLanguageName", inheritedLanguageId != null ? languages.get(inheritedLanguageId) : null);
        model.addAttribute("inheritedGenderName", inheritedGenderId != null ? genders.get(inheritedGenderId) : null);
        model.addAttribute("inheritedEthnicityName", inheritedEthnicityId != null ? ethnicities.get(inheritedEthnicityId) : null);
        
        // Tab and plays data
        model.addAttribute("activeTab", tab);
        java.util.Map<Integer, Integer[]> yearRanks = detailPlaysService.yearRanks(DetailPlaysService.Kind.SONG, id);
        model.addAttribute("ranksByYear", DetailPlaysService.overallByYear(yearRanks));
        model.addAttribute("playsTab", detailPlaysService.build(detailPlaysService.songScope(id), yearRanks));
        
        // Add featured artists for this song (for editing)
        model.addAttribute("featuredArtists", songService.getFeaturedArtistsForSong(id));
        
        // Featured Artists tab (always pre-loaded)
        model.addAttribute("songAssociations", detailAssociationsService.songTab(id));
        
        // Always load plays data (eager loading for all tabs)
        int pageSize = appConfigService.getSongDetailPlaysPageSize();
        model.addAttribute("plays", songService.getPlaysForSong(id, playsPage, pageSize));
        long playsTotalCount = songService.countPlaysForSong(id);
        model.addAttribute("playsTotalCount", playsTotalCount);
        model.addAttribute("playsPage", playsPage);
        model.addAttribute("playsTotalPages", (int) Math.ceil((double) playsTotalCount / pageSize));
        
        // Seasonal/yearly chart placements for the General tab chart block and the Chart History tab
        List<Map<String, Object>> seasonalChartHistory = chartService.getChartHistoryForItem(id, "song", "seasonal");
        List<Map<String, Object>> yearlyChartHistory = chartService.getChartHistoryForItem(id, "song", "yearly");
        model.addAttribute("seasonalChartHistory", seasonalChartHistory);
        model.addAttribute("yearlyChartHistory", yearlyChartHistory);

        // Always load weekly chart history (eager loading for all tabs)
        List<library.dto.ChartHistoryDTO> songChartHistory = chartService.getSongChartHistory(id);
        
        // Profile ranks - optimized single query
        java.util.Map<String, Integer> rankings = songService.getAllSongRankings(id);
        model.addAttribute("rankByGender", rankings.get("gender"));
        model.addAttribute("rankByGenre", rankings.get("genre"));
        model.addAttribute("rankBySubgenre", rankings.get("subgenre"));
        model.addAttribute("rankByEthnicity", rankings.get("ethnicity"));
        model.addAttribute("rankByLanguage", rankings.get("language"));
        model.addAttribute("rankByCountry", rankings.get("country"));
        
        // Add Spanish Rap rank (special combination)
        if (songService.isSongSpanishRap(id)) {
            model.addAttribute("rankBySpanishRap", songService.getSongSpanishRapRank(id));
            model.addAttribute("rapGenreId", lookupRepository.getGenreIdByName("Rap"));
            model.addAttribute("spanishLanguageId", lookupRepository.getLanguageIdByName("Spanish"));
        }

        // Weekly chart run, then the overall, release year, artist and album ranks
        model.addAttribute("weeklyChartStats", chartService.getSongWeeklyChartStats(id));
        model.addAttribute("overallPosition", songService.getSongOverallPosition(id));
        model.addAttribute("totalSongCount", songService.getSongCount());
        model.addAttribute("rankByReleaseYear", songService.getSongRankByReleaseYear(id));
        model.addAttribute("releaseYear", songService.getSongReleaseYear(id));
        model.addAttribute("rankByArtist", songService.getSongRankByArtist(id));
        model.addAttribute("rankByAlbum", songService.getSongRankByAlbum(id));

        // TRL, Vato's Cuntdown and Billboard Hot 100 runs (General tab rows and the Chart History tab)
        Map<String, Object> trlStats = trlService.getTrlStatsBySongId(id);
        Map<String, Object> pcStats = pcService.getPcStatsBySongId(id);
        Map<String, Object> billboardHot100Stats = billboardHot100Service.getStatsBySongId(id);
        model.addAttribute("trlStats", trlStats);
        model.addAttribute("pcStats", pcStats);
        model.addAttribute("billboardHot100Stats", billboardHot100Stats);
        model.addAttribute("chartHistoryView", detailChartHistoryService.forSong(id, songEntity.getName(),
                songEntity.getAlbumId(), (String) model.getAttribute("heroReleaseDate"),
                songChartHistory, seasonalChartHistory, yearlyChartHistory,
                billboardHot100Stats, pcStats, trlStats));

        // Extended stats for detail page - age at release
        if (artist != null && artist.getBirthDate() != null) {
            if (effectiveReleaseDate != null) {
                long ageAtRelease = java.time.temporal.ChronoUnit.YEARS.between(artist.getBirthDate(), effectiveReleaseDate);
                model.addAttribute("ageAtRelease", ageAtRelease);
            }
        }

        return "songs/detail";
    }
    
    @PostMapping("/{id}")
    public String updateSong(@PathVariable Integer id,
                             @ModelAttribute Song song,
                             @RequestParam(required = false) List<Integer> tags,
                             HttpServletRequest request) {
        song.setId(id);
        songService.saveSong(song);
        tagService.saveSongTags(id, tags);
        return DetailRedirects.backTo("/songs/" + id, request);
    }

    @PostMapping("/bulk-tags")
    @ResponseBody
    public ResponseEntity<Map<String, Object>> addBulkSongTags(@RequestBody BulkSongTagRequest request) {
        List<Integer> songIds = request != null ? request.songIds() : List.of();
        List<Integer> tagIds = request != null ? request.tagIds() : List.of();

        if (songIds == null || songIds.isEmpty()) {
            return ResponseEntity.badRequest().body(Map.of("message", "Select at least one song"));
        }
        if (tagIds == null || tagIds.isEmpty()) {
            return ResponseEntity.badRequest().body(Map.of("message", "Select at least one tag"));
        }

        int appliedCount = tagService.addSongTags(songIds, tagIds);
        return ResponseEntity.ok(Map.of(
                "message", "Tags applied",
                "songCount", songIds.size(),
                "tagCount", tagIds.size(),
                "appliedCount", appliedCount
        ));
    }

    private record BulkSongTagRequest(List<Integer> songIds, List<Integer> tagIds) {
    }

    @PostMapping("/{id}/linked-songs")
    public String updateLinkedSongs(@PathVariable Integer id,
                                    @RequestParam(required = false) List<Integer> linkedSongIds,
                                    HttpServletRequest request) {
        java.util.Set<Integer> impactedSongIds = songLinkService.saveLinkedSongs(id, linkedSongIds);
        if (appConfigService.isCombineLinkedSongsEnabled()) {
            chartService.regenerateAffectedWeeklySongChartsForSongIds(impactedSongIds);
        }
        return DetailRedirects.backTo("/songs/" + id, request);
    }
    
    @GetMapping("/{id}/image")
    public ResponseEntity<byte[]> getSongImage(@PathVariable Integer id,
                               @RequestParam(required = false, defaultValue = "false") boolean thumbnail,
                               @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch) {
        return library.util.ImageResponses.image(songService.getSongImage(id), thumbnail, ifNoneMatch);
    }
    
    /** The app's cover rule in one URL: album art, then the song's own art; 404 (the generic cover) when neither exists. */
    @GetMapping("/{id}/cover")
    public ResponseEntity<byte[]> getSongCover(@PathVariable Integer id,
                               @RequestParam(required = false, defaultValue = "false") boolean thumbnail,
                               @RequestHeader(value = "If-None-Match", required = false) String ifNoneMatch) {
        return library.util.ImageResponses.image(songService.getSongCover(id), thumbnail, ifNoneMatch);
    }

    @PostMapping("/{id}/image")
    @ResponseBody
    public String uploadSongImage(@PathVariable Integer id, @RequestParam("image") MultipartFile file) {
        try {
            if (file.isEmpty()) {
                return "error";
            }
            
            songService.updateSongImage(id, file.getBytes());
            return "success";
        } catch (Exception e) {
            e.printStackTrace();
            return "error";
        }
    }
    
    @DeleteMapping("/{id}/image")
    @ResponseBody
    public String deleteSongImage(@PathVariable Integer id) {
        try {
            songService.updateSongImage(id, null);
            return "success";
        } catch (Exception e) {
            e.printStackTrace();
            return "error";
        }
    }
    
    // Gallery endpoints for secondary images
    @GetMapping("/{id}/images")
    @ResponseBody
    public List<Map<String, Object>> getSongImages(@PathVariable Integer id) {
        return songService.getSecondaryImageMetadata(id);
    }

    @GetMapping("/{id}/images/{imageId}")
    @ResponseBody
    public byte[] getSecondaryImage(@PathVariable Integer id, @PathVariable Integer imageId) {
        return songService.getSecondaryImage(imageId);
    }

    @PostMapping("/{id}/images")
    @ResponseBody
    public String addSecondaryImage(@PathVariable Integer id, @RequestParam("image") MultipartFile file) {
        try {
            if (file.isEmpty()) {
                return "error";
            }
            boolean added = songService.addSecondaryImage(id, file.getBytes());
            return added ? "success" : "duplicate";
        } catch (Exception e) {
            e.printStackTrace();
            return "error";
        }
    }

    @DeleteMapping("/{id}/images/{imageId}")
    @ResponseBody
    public String deleteSecondaryImage(@PathVariable Integer id, @PathVariable Integer imageId) {
        try {
            songService.deleteSecondaryImage(imageId);
            return "success";
        } catch (Exception e) {
            e.printStackTrace();
            return "error";
        }
    }

    @PostMapping("/{id}/images/{imageId}/set-default")
    @ResponseBody
    public String setImageAsDefault(@PathVariable Integer id, @PathVariable Integer imageId) {
        try {
            songService.swapToDefault(id, imageId);
            return "success";
        } catch (Exception e) {
            e.printStackTrace();
            return "error";
        }
    }

    @DeleteMapping("/{id}")
    @ResponseBody
    public String deleteSong(@PathVariable Integer id) {
        try {
            songService.deleteSong(id);
            return "success";
        } catch (IllegalStateException e) {
            return "error:" + e.getMessage();
        } catch (Exception e) {
            e.printStackTrace();
            return "error";
        }
    }

    /**
     * Fetch release date and song length from iTunes XML by artist/album/song names.
     * Accepts JSON body: { "songName": "...", "artistName": "...", "albumName": "..." }
     */
    @PostMapping("/fetch-itunes-by-fields")
    @ResponseBody
    public Map<String, Object> fetchItunesByFields(@RequestBody Map<String, String> payload) {
        Map<String, Object> response = new java.util.HashMap<>();

        try {
            String songName = payload.get("songName");
            String artistName = payload.get("artistName");
            String albumName = payload.get("albumName");

            if ((songName == null || songName.trim().isEmpty()) && (artistName == null || artistName.trim().isEmpty())) {
                response.put("success", false);
                response.put("message", "Missing song or artist name");
                return response;
            }

            iTunesLibraryService.iTunesTrackData trackData =
                    iTunesLibraryService.findTrackData(songName, artistName, albumName);

            if (trackData != null) {
                // Determine whether we should populate the song's release date
                String albumReleaseDate = null;
                if (albumName != null && artistName != null && !albumName.trim().isEmpty() && !artistName.trim().isEmpty()) {
                    albumReleaseDate = albumService.findAlbumReleaseDateByNameAndArtist(albumName, artistName);
                }

                boolean populateReleaseDate = false;
                if (albumReleaseDate == null || albumReleaseDate.trim().isEmpty()) {
                    // No album release date -> safe to populate
                    populateReleaseDate = true;
                } else if (trackData.releaseDate != null && !trackData.releaseDate.equals(albumReleaseDate)) {
                    // Only populate if different from album release date
                    populateReleaseDate = true;
                }

                response.put("success", true);
                response.put("songName", trackData.songName);
                response.put("releaseDate", trackData.releaseDate);
                response.put("lengthSeconds", trackData.lengthSeconds);
                response.put("trackNumber", trackData.trackNumber);
                response.put("matchType", trackData.matchType);
                response.put("populateReleaseDate", populateReleaseDate);
                if (trackData.lengthSeconds != null) {
                    int minutes = trackData.lengthSeconds / 60;
                    int seconds = trackData.lengthSeconds % 60;
                    response.put("lengthFormatted", String.format("%d:%02d", minutes, seconds));
                }
            } else {
                response.put("success", false);
                response.put("message", "Song not found in iTunes library");
            }

        } catch (Exception e) {
            e.printStackTrace();
            response.put("success", false);
            response.put("message", "Error: " + e.getMessage());
        }

        return response;
    }
    
    @GetMapping("/api/duplicate")
    @ResponseBody
    public ResponseEntity<Map<String, Boolean>> checkDuplicate(
            @RequestParam Integer artistId, @RequestParam String name) {
        return ResponseEntity.ok().cacheControl(org.springframework.http.CacheControl.noStore())
                .body(Map.of("exists", songService.songExists(artistId, name)));
    }

    @PostMapping("/create")
    @ResponseBody
    public Map<String, Object> createSong(@RequestBody Song song) {
        try {
            Song created = songService.createSong(song);
            Map<String, Object> response = new java.util.HashMap<>();
            response.put("id", created.getId());
            response.put("name", created.getName());
            return response;
        } catch (Exception e) {
            e.printStackTrace();
            throw new RuntimeException("Failed to create song");
        }
    }
    
    // ============================================
    // Featured Artists API Endpoints
    // ============================================
    
    /**
     * Search artists by name for the featured artists autocomplete
     */
    @GetMapping("/api/artists/search")
    @ResponseBody
    public List<FeaturedArtistDTO> searchArtists(@RequestParam String q) {
        return songService.searchArtists(q, 10);
    }
    
    /**
     * Save featured artists for a song
     */
    @PostMapping("/{id}/featured-artists")
    @ResponseBody
    public String saveFeaturedArtists(@PathVariable Integer id, @RequestBody List<Integer> artistIds) {
        try {
            songService.saveFeaturedArtists(id, artistIds);
            return "success";
        } catch (Exception e) {
            e.printStackTrace();
            return "error";
        }
    }
    
    /**
     * Search songs by name for the unmatched plays assignment
     */
    @GetMapping("/api/search")
    @ResponseBody
    public List<Map<String, Object>> searchSongsForApi(
            @RequestParam(required = false) String artist,
            @RequestParam(required = false) String song,
            @RequestParam(required = false, defaultValue = "0") int limit) {
        return songService.searchSongs(artist, song, limit);
    }
    
    /**
     * Get all songs matching the current filters for playlist export (no pagination)
     * Returns minimal data needed for iTunes validation: id, name, artist, album
     */
    @GetMapping("/api/export")
    @ResponseBody
    public List<Map<String, Object>> getFilteredSongsForExport(
            @RequestParam(required = false) String q,
            @RequestParam(required = false) List<Integer> artist,
            @RequestParam(required = false) String artistMode,
            @RequestParam(required = false) List<Integer> featuredArtist,
            @RequestParam(required = false) String album,
            @RequestParam(required = false) List<Integer> genre,
            @RequestParam(required = false) String genreMode,
            @RequestParam(required = false) List<Integer> subgenre,
            @RequestParam(required = false) String subgenreMode,
            @RequestParam(required = false) List<Integer> language,
            @RequestParam(required = false) String languageMode,
            @RequestParam(required = false) List<Integer> gender,
            @RequestParam(required = false) String genderMode,
            @RequestParam(required = false) List<Integer> ethnicity,
            @RequestParam(required = false) String ethnicityMode,
            @RequestParam(required = false) List<String> country,
            @RequestParam(required = false) String countryMode,
            @RequestParam(required = false) List<Integer> tag,
            @RequestParam(required = false) String tagMode,
            @RequestParam(required = false) List<String> account,
            @RequestParam(required = false) String accountMode,
            @RequestParam(required = false) Integer ageMin,
            @RequestParam(required = false) Integer ageMax,
            @RequestParam(required = false) String ageMode,
            @RequestParam(required = false) Integer ageAtReleaseMin,
            @RequestParam(required = false) Integer ageAtReleaseMax,
            @RequestParam(required = false) String birthDate,
            @RequestParam(required = false) String birthDateFrom,
            @RequestParam(required = false) String birthDateTo,
            @RequestParam(required = false) String birthDateMode,
            @RequestParam(required = false) String deathDate,
            @RequestParam(required = false) String deathDateFrom,
            @RequestParam(required = false) String deathDateTo,
            @RequestParam(required = false) String deathDateMode,
            @RequestParam(required = false) String releaseDate,
            @RequestParam(required = false) String releaseDateFrom,
            @RequestParam(required = false) String releaseDateTo,
            @RequestParam(required = false) String releaseDateMode,
            @RequestParam(required = false) String firstListenedDate,
            @RequestParam(required = false) String firstListenedDateFrom,
            @RequestParam(required = false) String firstListenedDateTo,
            @RequestParam(required = false) String firstListenedDateMode,
            @RequestParam(required = false) String lastListenedDate,
            @RequestParam(required = false) String lastListenedDateFrom,
            @RequestParam(required = false) String lastListenedDateTo,
            @RequestParam(required = false) String lastListenedDateMode,
            @RequestParam(required = false) String listenedDateFrom,
            @RequestParam(required = false) String listenedDateTo,
            @RequestParam(required = false) String organized,
            @RequestParam(required = false) Integer imageCountMin,
            @RequestParam(required = false) Integer imageCountMax,
            @RequestParam(required = false) String hasFeaturedArtists,
            @RequestParam(required = false) String isBand,
            @RequestParam(required = false) String isSingle,
            @RequestParam(required = false) String inItunes,
            @RequestParam(required = false) Integer playCountMin,
            @RequestParam(required = false) Integer playCountMax,
            @RequestParam(required = false) Integer trackNumber,
            @RequestParam(required = false) String trackNumberMode,
            @RequestParam(required = false) Integer lengthMin,
            @RequestParam(required = false) Integer lengthMax,
            @RequestParam(required = false) String lengthMode,
            @RequestParam(required = false) Integer weeklyChartPeak,
            @RequestParam(required = false) String weeklyChartPeakMode,
            @RequestParam(required = false) Integer weeklyChartWeeks,
            @RequestParam(required = false) Integer weeklyChartPeakWeeks,
            @RequestParam(required = false) String weeklyChartPeakWeeksMode,
            @RequestParam(required = false) String weeklyChartDateFrom,
            @RequestParam(required = false) String weeklyChartDateTo,
            @RequestParam(required = false) String weeklyChartSeason,
            @RequestParam(required = false) Integer trlPeak,
            @RequestParam(required = false) String trlPeakMode,
            @RequestParam(required = false) Integer trlDays,
            @RequestParam(required = false) Integer trlDaysAtPeak,
            @RequestParam(required = false) String trlDaysAtPeakMode,
            @RequestParam(required = false) String trlDateFrom,
            @RequestParam(required = false) String trlDateTo,
            @RequestParam(required = false) Integer vatosCuntdownPeak,
            @RequestParam(required = false) String vatosCuntdownPeakMode,
            @RequestParam(required = false) Integer vatosCuntdownDays,
            @RequestParam(required = false) Integer vatosCuntdownDaysAtPeak,
            @RequestParam(required = false) String vatosCuntdownDaysAtPeakMode,
            @RequestParam(required = false) String vatosCuntdownDateFrom,
            @RequestParam(required = false) String vatosCuntdownDateTo,
            @RequestParam(required = false) Integer billboardPeak,
            @RequestParam(required = false) String billboardPeakMode,
            @RequestParam(required = false) Integer billboardWeeks,
            @RequestParam(required = false) Integer billboardWeeksAtPeak,
            @RequestParam(required = false) String billboardWeeksAtPeakMode,
            @RequestParam(required = false) String billboardDateFrom,
            @RequestParam(required = false) String billboardDateTo,
            @RequestParam(required = false) Integer seasonalChartPeak,
            @RequestParam(required = false) Integer seasonalChartSeasons,
            @RequestParam(required = false) String seasonalChartDateFrom,
            @RequestParam(required = false) String seasonalChartDateTo,
            @RequestParam(required = false) String seasonalChartSeason,
            @RequestParam(required = false) Integer yearlyChartPeak,
            @RequestParam(required = false) Integer yearlyChartYears,
            @RequestParam(required = false) String yearlyChartDateFrom,
            @RequestParam(required = false) String yearlyChartDateTo,
            @RequestParam(defaultValue = "plays") String sortby,
            @RequestParam(defaultValue = "desc") String sortdir,
            @RequestParam(required = false) String sortby2,
            @RequestParam(required = false) String sortdir2,
            @RequestParam(required = false) String sortby3,
            @RequestParam(required = false) String sortdir3,
            @RequestParam(required = false) Integer randomSeed,
            @RequestParam(defaultValue = "10000") int limit) {
        
        // Convert date formats
        String releaseDateConverted = DateFormatUtils.convertToIsoFormat(releaseDate);
        String releaseDateFromConverted = DateFormatUtils.convertToIsoFormat(releaseDateFrom);
        String releaseDateToConverted = DateFormatUtils.convertToIsoFormat(releaseDateTo);
        String firstListenedDateConverted = DateFormatUtils.convertToIsoFormat(firstListenedDate);
        String firstListenedDateFromConverted = DateFormatUtils.convertToIsoFormat(firstListenedDateFrom);
        String firstListenedDateToConverted = DateFormatUtils.convertToIsoFormat(firstListenedDateTo);
        String lastListenedDateConverted = DateFormatUtils.convertToIsoFormat(lastListenedDate);
        String lastListenedDateFromConverted = DateFormatUtils.convertToIsoFormat(lastListenedDateFrom);
        String lastListenedDateToConverted = DateFormatUtils.convertToIsoFormat(lastListenedDateTo);
        String listenedDateFromConverted = DateFormatUtils.convertToIsoFormat(listenedDateFrom);
        String listenedDateToConverted = DateFormatUtils.convertToIsoFormat(listenedDateTo);
        String birthDateConverted = DateFormatUtils.convertToIsoFormat(birthDate);
        String birthDateFromConverted = DateFormatUtils.convertToIsoFormat(birthDateFrom);
        String birthDateToConverted = DateFormatUtils.convertToIsoFormat(birthDateTo);
        String deathDateConverted = DateFormatUtils.convertToIsoFormat(deathDate);
        String deathDateFromConverted = DateFormatUtils.convertToIsoFormat(deathDateFrom);
        String deathDateToConverted = DateFormatUtils.convertToIsoFormat(deathDateTo);
        String weeklyChartDateFromConverted = DateFormatUtils.convertToIsoFormat(weeklyChartDateFrom);
        String weeklyChartDateToConverted = DateFormatUtils.convertToIsoFormat(weeklyChartDateTo);
        String trlDateFromConverted = DateFormatUtils.convertToIsoFormat(trlDateFrom);
        String trlDateToConverted = DateFormatUtils.convertToIsoFormat(trlDateTo);
        String vatosCuntdownDateFromConverted = DateFormatUtils.convertToIsoFormat(vatosCuntdownDateFrom);
        String vatosCuntdownDateToConverted = DateFormatUtils.convertToIsoFormat(vatosCuntdownDateTo);
        String billboardDateFromConverted = DateFormatUtils.convertToIsoFormat(billboardDateFrom);
        String billboardDateToConverted = DateFormatUtils.convertToIsoFormat(billboardDateTo);
        String seasonalChartDateFromConverted = DateFormatUtils.convertToIsoFormat(seasonalChartDateFrom);
        String seasonalChartDateToConverted = DateFormatUtils.convertToIsoFormat(seasonalChartDateTo);
        String yearlyChartDateFromConverted = DateFormatUtils.convertToIsoFormat(yearlyChartDateFrom);
        String yearlyChartDateToConverted = DateFormatUtils.convertToIsoFormat(yearlyChartDateTo);
        String itunesIdsJson = songService.getItunesSongIdsJson(inItunes);
        List<Integer> artistFilter = ArtistFilterMode.encode(artist, artistMode);
        
        // Get all songs matching filters (using a large limit instead of pagination)
        List<SongCardDTO> songs = songService.getSongs(
                q, artistFilter, featuredArtist, album, genre, genreMode,
                subgenre, subgenreMode, language, languageMode, gender, genderMode,
                ethnicity, ethnicityMode, country, countryMode, tag, tagMode, account, accountMode,
                releaseDateConverted, releaseDateFromConverted, releaseDateToConverted, releaseDateMode,
                firstListenedDateConverted, firstListenedDateFromConverted, firstListenedDateToConverted, firstListenedDateMode,
                lastListenedDateConverted, lastListenedDateFromConverted, lastListenedDateToConverted, lastListenedDateMode,
                listenedDateFromConverted, listenedDateToConverted,
                organized, imageCountMin, imageCountMax, hasFeaturedArtists, isBand, isSingle,
            ageMin, ageMax, ageMode,
            ageAtReleaseMin, ageAtReleaseMax,
            birthDateConverted, birthDateFromConverted, birthDateToConverted, birthDateMode,
            deathDateConverted, deathDateFromConverted, deathDateToConverted, deathDateMode,
            itunesIdsJson, inItunes,
                playCountMin, playCountMax,
                trackNumber, trackNumberMode,
            lengthMin, lengthMax, lengthMode,
            weeklyChartPeak, weeklyChartPeakMode, weeklyChartWeeks, weeklyChartPeakWeeks, weeklyChartPeakWeeksMode,
            weeklyChartDateFromConverted, weeklyChartDateToConverted, weeklyChartSeason,
            trlPeak, trlPeakMode, trlDays, trlDaysAtPeak, trlDaysAtPeakMode,
            trlDateFromConverted, trlDateToConverted,
            vatosCuntdownPeak, vatosCuntdownPeakMode, vatosCuntdownDays, vatosCuntdownDaysAtPeak, vatosCuntdownDaysAtPeakMode,
            vatosCuntdownDateFromConverted, vatosCuntdownDateToConverted,
            billboardPeak, billboardPeakMode, billboardWeeks, billboardWeeksAtPeak, billboardWeeksAtPeakMode,
            billboardDateFromConverted, billboardDateToConverted,
            seasonalChartPeak, seasonalChartSeasons,
            seasonalChartDateFromConverted, seasonalChartDateToConverted, seasonalChartSeason,
            yearlyChartPeak, yearlyChartYears,
            yearlyChartDateFromConverted, yearlyChartDateToConverted,
            sortby, sortdir, sortby2, sortdir2, sortby3, sortdir3, randomSeed, 0, limit, true
        );
        
        // Convert to minimal export format
        return songs.stream().map(song -> {
            Map<String, Object> map = new java.util.HashMap<>();
            map.put("id", song.getId());
            map.put("name", song.getName());
            map.put("artist", song.getArtistName());
            map.put("album", song.getAlbumName());
            return map;
        }).toList();
    }

}


