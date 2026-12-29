package library.service;

import library.dto.ChartHistoryDTO;
import library.dto.ChartHistoryViewDTO;
import library.dto.ChartHistoryViewDTO.Board;
import library.dto.ChartHistoryViewDTO.BoardCell;
import library.dto.ChartHistoryViewDTO.BoardColumn;
import library.dto.ChartHistoryViewDTO.BoardRow;
import library.dto.ChartHistoryViewDTO.BoardStat;
import library.dto.ChartHistoryViewDTO.Calendar;
import library.dto.ChartHistoryViewDTO.CalendarCell;
import library.dto.ChartHistoryViewDTO.CalendarGrid;
import library.dto.ChartHistoryViewDTO.CalendarItem;
import library.dto.ChartHistoryViewDTO.CalendarYear;
import library.dto.ChartHistoryViewDTO.HitCard;
import library.dto.ChartHistoryViewDTO.HitSection;
import org.springframework.stereotype.Service;

import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Builds the Chart History tab of the detail pages from the chart data the controllers already load
 * (no queries of its own): the overview scoreboard, the hit cards per run chart
 * and the Seasonal + Yearly calendar.
 */
@Service
public class DetailChartHistoryService {

    static final int WEEKLY_SONG_SCALE = 20;
    static final int WEEKLY_ALBUM_SCALE = 10;
    static final int BB_SCALE = 100;
    static final int COUNTDOWN_SCALE = 10;
    private static final String[] SEASONS = {"Winter", "Spring", "Summer", "Fall"};

    /** One seasonal or yearly chart placement. note: "feat. on X" / "by X", or null. */
    public record Placement(String name, String href, String periodKey, int position, String note) {
    }

    /** page: artist, album or song (the detail page the tab sits on). */
    record Charts(List<HitCard> weeklySongs, List<HitCard> weeklyAlbums,
                  List<HitCard> bb, List<HitCard> pc, List<HitCard> trl,
                  List<Placement> seasonalSongs, List<Placement> yearlySongs,
                  List<Placement> seasonalAlbums, List<Placement> yearlyAlbums, String page) {
        boolean singleSong() {
            return "song".equals(page);
        }

        boolean albumPage() {
            return "album".equals(page);
        }
    }

    /** bb / pc / trl rows may carry owner_id, owner_name and featured_on (the toggle-scoped artist queries). */
    public ChartHistoryViewDTO forArtist(int artistId, List<ChartHistoryDTO> songs, List<ChartHistoryDTO> albums,
                                         List<Map<String, Object>> seasonalSongs, List<Map<String, Object>> yearlySongs,
                                         List<Map<String, Object>> seasonalAlbums, List<Map<String, Object>> yearlyAlbums,
                                         List<Map<String, Object>> bb, List<Map<String, Object>> pc,
                                         List<Map<String, Object>> trl) {
        return build(new Charts(weeklyCards(songs), weeklyCards(albums),
                recapCards(bb, "bb", artistId), recapCards(pc, "pc", artistId), recapCards(trl, "trl", artistId),
                placements(seasonalSongs, "song"), placements(yearlySongs, "song"),
                placements(seasonalAlbums, "album"), placements(yearlyAlbums, "album"), "artist"));
    }

    public ChartHistoryViewDTO forAlbum(int albumId, String albumName, List<ChartHistoryDTO> albumHistory,
                                        List<Map<String, Object>> albumSongs,
                                        List<Map<String, Object>> seasonalAlbum, List<Map<String, Object>> yearlyAlbum,
                                        List<Map<String, Object>> seasonalSongs, List<Map<String, Object>> yearlySongs,
                                        List<Map<String, Object>> bb, List<Map<String, Object>> pc,
                                        List<Map<String, Object>> trl) {
        String albumHref = "/albums/" + albumId;
        return build(new Charts(albumSongCards(albumSongs, albumId), weeklyCards(albumHistory),
                recapCards(bb, "bb", null, albumId), recapCards(pc, "pc", null, albumId), recapCards(trl, "trl", null, albumId),
                placements(seasonalSongs, "song"), placements(yearlySongs, "song"),
                itemPlacements(seasonalAlbum, albumName, albumHref), itemPlacements(yearlyAlbum, albumName, albumHref), "album"));
    }

    /** releaseLabel: the song's release date (its album's when it has none) as dd-MMM-yyyy, or null. */
    public ChartHistoryViewDTO forSong(int songId, String songName, Integer albumId, String releaseLabel,
                                       List<ChartHistoryDTO> songHistory,
                                       List<Map<String, Object>> seasonal, List<Map<String, Object>> yearly,
                                       Map<String, Object> bbStats, Map<String, Object> pcStats,
                                       Map<String, Object> trlStats) {
        String songHref = "/songs/" + songId;
        return build(new Charts(weeklyCards(songHistory), List.of(),
                songStatsCard(bbStats, "bb", songId, songName, albumId, releaseLabel),
                songStatsCard(pcStats, "pc", songId, songName, albumId, releaseLabel),
                songStatsCard(trlStats, "trl", songId, songName, albumId, releaseLabel),
                itemPlacements(seasonal, songName, songHref), itemPlacements(yearly, songName, songHref),
                List.of(), List.of(), "song"));
    }

    ChartHistoryViewDTO build(Charts c) {
        List<HitSection> sections = new ArrayList<>();
        if (!c.weeklySongs().isEmpty() || !c.weeklyAlbums().isEmpty()) {
            sections.add(new HitSection("weekly", "Weekly hits", "wks", WEEKLY_SONG_SCALE, WEEKLY_ALBUM_SCALE,
                    "/charts/weekly/{key}", sorted(c.weeklySongs()), sorted(c.weeklyAlbums())));
        }
        addRecapSection(sections, "bb", "Hot 100 hits", "wks", BB_SCALE, "/misc/billboard-hot-100/recaps?date={key}", c.bb());
        addRecapSection(sections, "pc", "Vato's Cuntdown hits", "days", COUNTDOWN_SCALE, "/misc/vatos-cuntdown/recaps?date={key}", c.pc());
        addRecapSection(sections, "trl", "TRL hits", "days", COUNTDOWN_SCALE, "/misc/trl/recaps?date={key}", c.trl());

        Calendar calendar = new Calendar(grid("songs", c.seasonalSongs(), c.yearlySongs()),
                grid("albums", c.seasonalAlbums(), c.yearlyAlbums()));
        return new ChartHistoryViewDTO(board(c), sections, calendar);
    }

    // ── Scoreboard ──

    /**
     * Charts across (only those with entries), songs and albums down. Artist page: Songs then Albums; album page:
     * This album then Its songs; song page: This song only. A row is left out when it has no entries at all.
     */
    Board board(Charts c) {
        List<BoardColumn> columns = new ArrayList<>();
        if (!c.weeklySongs().isEmpty() || !c.weeklyAlbums().isEmpty()) columns.add(new BoardColumn("weekly", "Weekly", "weekly"));
        if (!c.seasonalSongs().isEmpty() || !c.seasonalAlbums().isEmpty()) columns.add(new BoardColumn("seasonal", "Seasonal", "seasonal"));
        if (!c.yearlySongs().isEmpty() || !c.yearlyAlbums().isEmpty()) columns.add(new BoardColumn("yearly", "Yearly", "yearly"));
        if (!c.bb().isEmpty()) columns.add(new BoardColumn("bb", "Hot 100", "bb"));
        if (!c.pc().isEmpty()) columns.add(new BoardColumn("pc", "Vato's Cuntdown", "pc"));
        if (!c.trl().isEmpty()) columns.add(new BoardColumn("trl", "TRL", "trl"));

        boolean hasSongs = !c.weeklySongs().isEmpty() || !c.seasonalSongs().isEmpty() || !c.yearlySongs().isEmpty()
                || !c.bb().isEmpty() || !c.pc().isEmpty() || !c.trl().isEmpty();
        boolean hasAlbums = !c.weeklyAlbums().isEmpty() || !c.seasonalAlbums().isEmpty() || !c.yearlyAlbums().isEmpty();
        BoardRow songs = hasSongs
                ? boardRow("songs", c.singleSong() ? "This song" : c.albumPage() ? "Its songs" : "Songs", columns, c, c.singleSong())
                : null;
        BoardRow albums = hasAlbums
                ? boardRow("albums", c.albumPage() ? "This album" : "Albums", columns, c, c.albumPage())
                : null;
        List<BoardRow> rows = new ArrayList<>();
        for (BoardRow row : c.albumPage() ? new BoardRow[]{albums, songs} : new BoardRow[]{songs, albums}) {
            if (row != null) rows.add(row);
        }
        return new Board(columns, rows);
    }

    /** singleItem: the row is the page's own song or album, so counts of songs / albums would always read 1. */
    private BoardRow boardRow(String view, String label, List<BoardColumn> columns, Charts c, boolean singleItem) {
        boolean songs = "songs".equals(view);
        List<BoardCell> cells = new ArrayList<>();
        for (BoardColumn col : columns) {
            String key = col.key() + "-" + view;
            cells.add(switch (col.key()) {
                case "weekly" -> runCell(key, col, view, songs ? c.weeklySongs() : c.weeklyAlbums(), "week", singleItem);
                case "seasonal" -> placementCell(key, col, view, songs ? c.seasonalSongs() : c.seasonalAlbums(), true, singleItem);
                case "yearly" -> placementCell(key, col, view, songs ? c.yearlySongs() : c.yearlyAlbums(), false, singleItem);
                default -> songs
                        ? runCell(key, col, view, "bb".equals(col.key()) ? c.bb() : "pc".equals(col.key()) ? c.pc() : c.trl(),
                                "bb".equals(col.key()) ? "week" : "day", singleItem)
                        : emptyCell(key, col, view, "No album chart");
            });
        }
        return new BoardRow(view, label, cells);
    }

    /**
     * Run chart cell: how many songs / albums charted and their total time on the chart, then how many of them
     * reached the best peak and the weeks (or days) they spent there together. The page's own item leads with its time.
     */
    private BoardCell runCell(String key, BoardColumn col, String view, List<HitCard> cards, String unit, boolean singleItem) {
        if (cards.isEmpty()) {
            return emptyCell(key, col, view, "Not charted");
        }
        int best = cards.stream().mapToInt(HitCard::peak).min().orElse(0);
        List<HitCard> atBest = cards.stream().filter(card -> card.peak() == best).toList();
        int peakTime = atBest.stream().mapToInt(card -> intOr(card.atPeak())).sum();
        int time = cards.stream().mapToInt(HitCard::total).sum();
        BoardStat peakStat = peakTime > 0 ? stat(peakTime, unit) : null;
        String peakLabel = peakLabel(best, atBest.size(), view, peakTime, unit, singleItem);
        if (singleItem) {
            BoardStat onChart = new BoardStat("", number(time), plural(time, unit) + " on chart");
            return new BoardCell(key, col.key(), col.tone(), col.key(), view, best, onChart, null, null, peakStat, peakLabel, null);
        }
        return new BoardCell(key, col.key(), col.tone(), col.key(), view, best, stat(cards.size(), itemUnit(view)),
                stat(time, unit), stat(atBest.size(), itemUnit(view)), peakStat, peakLabel, null);
    }

    /**
     * Seasonal / yearly cell: the same counts in seasons / years. A single placement names its
     * period ("Winter 2024", "2024") instead of counting to one.
     */
    private BoardCell placementCell(String key, BoardColumn col, String view, List<Placement> placements,
                                    boolean seasonal, boolean singleItem) {
        if (placements.isEmpty()) {
            return emptyCell(key, col, view, "Not charted");
        }
        String unit = seasonal ? "season" : "year";
        int best = placements.stream().mapToInt(Placement::position).min().orElse(0);
        List<Placement> atBest = placements.stream().filter(p -> p.position() == best).toList();
        int peakItems = itemCount(atBest);
        BoardStat periods = placements.size() == 1
                ? periodStat(placements.get(0).periodKey(), seasonal)
                : stat(placements.stream().map(Placement::periodKey).distinct().count(), unit);
        BoardStat peakStat = stat(atBest.size(), unit);
        String peakLabel = peakLabel(best, peakItems, view, atBest.size(), unit, singleItem);
        if (singleItem) {
            return new BoardCell(key, col.key(), col.tone(), "calendar", view, best, periods, null, null,
                    placements.size() == 1 ? null : peakStat, peakLabel, null);
        }
        return new BoardCell(key, col.key(), col.tone(), "calendar", view, best, stat(itemCount(placements), itemUnit(view)),
                periods, stat(peakItems, itemUnit(view)), peakStat, peakLabel, null);
    }

    /** Different songs / albums among the placements. */
    private static int itemCount(List<Placement> placements) {
        return (int) placements.stream().map(p -> p.href() != null ? p.href() : String.valueOf(p.name())).distinct().count();
    }

    /** "12 songs peaked at #1, 39 weeks there in total"; the page's own item: "Peaked at #1, 9 weeks there in total". */
    private static String peakLabel(int best, int items, String view, int time, String unit, boolean singleItem) {
        return (singleItem ? "Peaked" : count(items, itemUnit(view)) + " peaked") + " at #" + best
                + (time > 0 ? ", " + count(time, unit) + " there in total" : "");
    }

    private static String itemUnit(String view) {
        return "songs".equals(view) ? "song" : "album";
    }

    private static BoardStat stat(long n, String unit) {
        return new BoardStat("", number(n), plural(n, unit));
    }

    /** "2024-Winter" reads Winter 2024. */
    private static BoardStat periodStat(String periodKey, boolean seasonal) {
        String[] parts = periodKey == null ? new String[0] : periodKey.split("-");
        if (seasonal && parts.length == 2) {
            return new BoardStat(parts[1], parts[0], "");
        }
        return new BoardStat("", String.valueOf(periodKey), "");
    }

    private static BoardCell emptyCell(String key, BoardColumn col, String view, String label) {
        return new BoardCell(key, col.key(), col.tone(), null, view, 0, null, null, null, null, null, label);
    }

    private static String number(long value) {
        return String.format(java.util.Locale.ENGLISH, "%,d", value);
    }

    /** Unit word for a count: 1 week, 2 weeks, 3 entries (the count itself is shown separately). */
    private static String plural(long n, String unit) {
        String counted = count(n, unit);
        return counted.substring(counted.indexOf(' ') + 1);
    }

    private void addRecapSection(List<HitSection> sections, String key, String title, String unit, int scale,
                                 String periodHref, List<HitCard> cards) {
        if (!cards.isEmpty()) {
            sections.add(new HitSection(key, title, unit, scale, scale, periodHref, sorted(cards), List.of()));
        }
    }

    /** Calendar cell colour: one (#1), top5 (#2-#5), top10 (#6-#10) or rest. */
    static String band(int position) {
        if (position <= 1) return "one";
        if (position <= 5) return "top5";
        if (position <= 10) return "top10";
        return "rest";
    }

    // ── Calendar ──

    CalendarGrid grid(String view, List<Placement> seasonal, List<Placement> yearly) {
        if (seasonal.isEmpty() && yearly.isEmpty()) {
            return null;
        }
        TreeMap<Integer, List<List<Placement>>> byYear = new TreeMap<>();
        for (Placement p : seasonal) {
            String[] parts = p.periodKey() == null ? new String[0] : p.periodKey().split("-");
            Integer year = parts.length == 2 ? parseYear(parts[0]) : null;
            int season = parts.length == 2 ? seasonIndex(parts[1]) : -1;
            if (year != null && season >= 0) {
                cellsFor(byYear, year).get(season).add(p);
            }
        }
        for (Placement p : yearly) {
            Integer year = parseYear(p.periodKey());
            if (year != null) {
                cellsFor(byYear, year).get(4).add(p);
            }
        }
        if (byYear.isEmpty()) {
            return null;
        }
        String prefix = view.substring(0, 1);
        List<CalendarYear> years = new ArrayList<>();
        String selectedId = null;
        int selectedPos = Integer.MAX_VALUE;
        int seasonsCharted = 0;
        int numberOnes = 0;
        for (int year = byYear.firstKey(); year <= byYear.lastKey(); year++) {
            List<List<Placement>> lists = byYear.containsKey(year) ? byYear.get(year) : emptyCells();
            List<CalendarCell> cells = new ArrayList<>();
            for (int i = 0; i < 5; i++) {
                List<CalendarItem> items = lists.get(i).stream()
                        .sorted(Comparator.comparingInt(Placement::position).thenComparing(Placement::name, Comparator.nullsLast(String.CASE_INSENSITIVE_ORDER)))
                        .map(p -> new CalendarItem(p.name(), p.href(), p.position(), p.note()))
                        .toList();
                String id = prefix + "-" + year + "-" + i;
                boolean season = i < 4;
                String label = season ? SEASONS[i] + " " + year : year + " year-end";
                String href = season ? "/charts/seasonal/" + year + "-" + SEASONS[i] : "/charts/yearly/" + year;
                String band = items.isEmpty() ? "none" : band(items.get(0).position());
                cells.add(new CalendarCell(id, label, season ? "season" : "year", href, band, items));
                if (!items.isEmpty()) {
                    if (season) seasonsCharted++;
                    if (items.get(0).position() == 1) numberOnes++;
                    // Best placement wins; on ties the later cell (more recent) wins
                    if (items.get(0).position() <= selectedPos) {
                        selectedPos = items.get(0).position();
                        selectedId = id;
                    }
                }
            }
            years.add(new CalendarYear(year, cells));
        }
        return new CalendarGrid(view, years, selectedId, seasonsCharted, numberOnes);
    }

    private static List<List<Placement>> cellsFor(TreeMap<Integer, List<List<Placement>>> byYear, int year) {
        return byYear.computeIfAbsent(year, y -> emptyCells());
    }

    private static List<List<Placement>> emptyCells() {
        List<List<Placement>> cells = new ArrayList<>();
        for (int i = 0; i < 5; i++) {
            cells.add(new ArrayList<>());
        }
        return cells;
    }

    private static int seasonIndex(String season) {
        for (int i = 0; i < SEASONS.length; i++) {
            if (SEASONS[i].equalsIgnoreCase(season)) return i;
        }
        return -1;
    }

    private static Integer parseYear(String value) {
        if (value == null || !value.matches("\\d{4}")) return null;
        return Integer.parseInt(value);
    }

    // ── Card conversion ──

    List<HitCard> weeklyCards(List<ChartHistoryDTO> history) {
        if (history == null) return List.of();
        List<HitCard> cards = new ArrayList<>();
        for (ChartHistoryDTO d : history) {
            if (d.getId() == null || d.getPeakPosition() == null) continue;
            boolean album = "album".equals(d.getChartType());
            Cover cover = album ? new Cover(albumImage(d.getId()), null) : songCover(d.getId(), d.getAlbumId(), d.isHasImage());
            String sub = null;
            String subHref = null;
            if (d.getSourceArtistName() != null && (d.isFeaturedOn() || d.isFromGroup())) {
                sub = (d.isFeaturedOn() ? "feat. on " : "by ") + d.getSourceArtistName();
                subHref = d.getSourceArtistId() != null ? "/artists/" + d.getSourceArtistId() : null;
            }
            cards.add(new HitCard(album ? "album" : "song", d.getId(), d.getName(),
                    (album ? "/albums/" : "/songs/") + d.getId(), sub, subHref, cover.url(), cover.fallback(),
                    d.getPeakPosition(), intOr(d.getTotalWeeks()), d.getWeeksAtPeak(), d.getReleaseDate(),
                    d.getDebutDate(), d.getDebutWeek() != null ? "/charts/weekly/" + d.getDebutWeek() : null,
                    d.getPeakDate(), d.getPeakWeek() != null ? "/charts/weekly/" + d.getPeakWeek() : null,
                    (album ? "/charts/album/" : "/charts/song/") + d.getId() + "/run",
                    d.getTotalWeekBreakdownItems()));
        }
        return cards;
    }

    List<HitCard> albumSongCards(List<Map<String, Object>> albumSongs, int albumId) {
        if (albumSongs == null) return List.of();
        List<HitCard> cards = new ArrayList<>();
        for (Map<String, Object> s : albumSongs) {
            Integer peak = toInt(s.get("peakPosition"));
            Integer id = toInt(s.get("id"));
            if (!Boolean.TRUE.equals(s.get("charted")) || peak == null || id == null) continue;
            String name = str(s.get("name"));
            String debutWeek = str(s.get("debutWeek"));
            String peakWeek = str(s.get("peakWeek"));
            Cover cover = songCover(id, albumId, true);
            cards.add(new HitCard("song", id, name, "/songs/" + id, null, null, cover.url(), cover.fallback(),
                    peak, intOr(toInt(s.get("totalWeeks"))), toInt(s.get("weeksAtPeak")), null,
                    str(s.get("debutDate")), debutWeek != null ? "/charts/weekly/" + debutWeek : null,
                    str(s.get("peakDate")), peakWeek != null ? "/charts/weekly/" + peakWeek : null,
                    "/charts/song/" + id + "/run", null));
        }
        return cards;
    }

    /**
     * Hot 100 / Cuntdown / TRL rows (song_id, song_name, weeks_on_chart or days_on_countdown, ...). On the artist
     * page (pageArtistId set) a song owned by someone else gets "feat. on X" (featured_on = 1) or "by X" (a group).
     */
    List<HitCard> recapCards(List<Map<String, Object>> rows, String chart, Integer pageArtistId) {
        return recapCards(rows, chart, pageArtistId, null);
    }

    /** pageAlbumId: the album page's album, whose rows carry no album_id; other pages read album_id from each row. */
    List<HitCard> recapCards(List<Map<String, Object>> rows, String chart, Integer pageArtistId, Integer pageAlbumId) {
        if (rows == null) return List.of();
        boolean bb = "bb".equals(chart);
        List<HitCard> cards = new ArrayList<>();
        for (Map<String, Object> r : rows) {
            Integer id = toInt(r.get("song_id"));
            Integer peak = toInt(r.get("peak_position"));
            if (id == null || peak == null) continue;
            String name = str(r.get("song_name"));
            String debut = str(r.get("debut_date"));
            String peakDate = str(r.get("peak_date"));
            Integer ownerId = toInt(r.get("owner_id"));
            String ownerName = str(r.get("owner_name"));
            String sub = null;
            String subHref = null;
            if (pageArtistId != null && ownerId != null && ownerName != null && !ownerId.equals(pageArtistId)) {
                Integer featured = toInt(r.get("featured_on"));
                sub = (featured != null && featured == 1 ? "feat. on " : "by ") + ownerName;
                subHref = "/artists/" + ownerId;
            }
            Integer rowAlbumId = toInt(r.get("album_id"));
            Cover cover = songCover(id, rowAlbumId != null ? rowAlbumId : pageAlbumId, true);
            cards.add(new HitCard("song", id, name, "/songs/" + id, sub, subHref, cover.url(), cover.fallback(),
                    peak, intOr(toInt(r.get(bb ? "weeks_on_chart" : "days_on_countdown"))),
                    toInt(r.get(bb ? "weeks_at_peak" : "days_at_peak")), releaseLabel(r.get("release_date")),
                    displayDate(debut), recapHref(chart, debut), displayDate(peakDate), recapHref(chart, peakDate),
                    "/charts/" + chart + "/song/" + id + "/run", null));
        }
        return cards;
    }

    /** The song page's own Hot 100 / Cuntdown / TRL stats (weeksOnChart or daysOnCountdown, ...); releaseLabel: dd-MMM-yyyy or null. */
    List<HitCard> songStatsCard(Map<String, Object> stats, String chart, int songId, String songName, Integer albumId,
                                String releaseLabel) {
        if (stats == null) return List.of();
        Integer peak = toInt(stats.get("peakPosition"));
        if (peak == null) return List.of();
        boolean bb = "bb".equals(chart);
        String debut = str(stats.get("debutDate"));
        String peakDate = str(stats.get("peakDate"));
        Cover cover = songCover(songId, albumId, true);
        return List.of(new HitCard("song", songId, songName, "/songs/" + songId, null, null, cover.url(), cover.fallback(),
                peak, intOr(toInt(stats.get(bb ? "weeksOnChart" : "daysOnCountdown"))),
                toInt(stats.get(bb ? "weeksAtPeak" : "daysAtPeak")), releaseLabel,
                displayDate(debut), recapHref(chart, debut), displayDate(peakDate), recapHref(chart, peakDate),
                "/charts/" + chart + "/song/" + songId + "/run", null));
    }

    /** Artist / album song placements (songId+songName or albumId+albumName, featuredOn, fromGroup). */
    List<Placement> placements(List<Map<String, Object>> rows, String kind) {
        if (rows == null) return List.of();
        boolean song = "song".equals(kind);
        List<Placement> result = new ArrayList<>();
        for (Map<String, Object> r : rows) {
            Integer position = toInt(r.get("position"));
            Integer id = toInt(r.get(song ? "songId" : "albumId"));
            if (position == null) continue;
            String note = null;
            String source = str(r.get("sourceArtistName"));
            if (source != null && Boolean.TRUE.equals(r.get("featuredOn"))) {
                note = "feat. on " + source;
            } else if (source != null && Boolean.TRUE.equals(r.get("fromGroup"))) {
                note = "by " + source;
            }
            result.add(new Placement(str(r.get(song ? "songName" : "albumName")),
                    id != null ? (song ? "/songs/" : "/albums/") + id : null,
                    str(r.get("periodKey")), position, note));
        }
        return result;
    }

    /** Placements of the page's own item (position + periodKey only). */
    List<Placement> itemPlacements(List<Map<String, Object>> rows, String name, String href) {
        if (rows == null) return List.of();
        List<Placement> result = new ArrayList<>();
        for (Map<String, Object> r : rows) {
            Integer position = toInt(r.get("position"));
            if (position != null) {
                result.add(new Placement(name, href, str(r.get("periodKey")), position, null));
            }
        }
        return result;
    }

    // ── Helpers ──

    private static List<HitCard> sorted(List<HitCard> cards) {
        return cards.stream()
                .sorted(Comparator.comparingInt(HitCard::peak)
                        .thenComparing((HitCard c) -> intOr(c.atPeak()), Comparator.reverseOrder())
                        .thenComparing(HitCard::total, Comparator.reverseOrder())
                        .thenComparing(HitCard::name, Comparator.nullsLast(String.CASE_INSENSITIVE_ORDER)))
                .toList();
    }

    static String count(long n, String unit) {
        boolean consonantY = unit.length() > 1 && unit.endsWith("y") && "aeiou".indexOf(unit.charAt(unit.length() - 2)) < 0;
        String plural = consonantY ? unit.substring(0, unit.length() - 1) + "ies" : unit + "s";
        return n + " " + (n == 1 ? unit : plural);
    }

    /** A release date column (yyyy-MM-dd...) as dd-MMM-yyyy, the format the weekly cards use; null when missing. */
    static String releaseLabel(Object value) {
        String date = str(value);
        if (date == null || date.length() < 10) return null;
        return displayDate(date);
    }

    /**
     * yyyy-MM-dd (time part ignored) to dd-MMM-yyyy, so Hot 100 / Cuntdown / TRL cards read like the weekly ones;
     * anything else is returned as is.
     */
    static String displayDate(String value) {
        if (value == null || value.isBlank()) return null;
        String day = value.length() > 10 ? value.substring(0, 10) : value;
        if (day.matches("\\d{4}-\\d{2}-\\d{2}")) {
            return library.util.DateFormatUtils.formatIsoDateForDisplay(day);
        }
        return value;
    }

    private static String recapHref(String chart, String date) {
        if (date == null) return null;
        String base = switch (chart) {
            case "bb" -> "/misc/billboard-hot-100/recaps";
            case "pc" -> "/misc/vatos-cuntdown/recaps";
            default -> "/misc/trl/recaps";
        };
        return base + "?date=" + URLEncoder.encode(date, StandardCharsets.UTF_8);
    }

    /** A card's thumbnail and the one tried when it fails to load. */
    record Cover(String url, String fallback) {
    }

    /**
     * The app's cover rule for a song card: album art first, then the song's own art (songArt: whether the song may
     * have any; the album URL fails to load when the album has none), then the generic cover.
     */
    static Cover songCover(int songId, Integer albumId, boolean songArt) {
        String song = songArt ? "/songs/" + songId + "/image?thumbnail=true" : null;
        return albumId != null ? new Cover(albumImage(albumId), song) : new Cover(song, null);
    }

    private static String albumImage(int id) {
        return library.util.CoverUrls.album(id);
    }

    private static int intOr(Integer value) {
        return value != null ? value : 0;
    }

    private static Integer toInt(Object value) {
        return value instanceof Number n ? n.intValue() : null;
    }

    private static String str(Object value) {
        return value != null ? value.toString() : null;
    }
}
