package library.dto;

import java.util.List;

/**
 * Chart History tab of the artist, album and song detail pages: the overview scoreboard (the switcher),
 * a card grid per run chart (Weekly, Hot 100, Cuntdown, TRL) and the Seasonal + Yearly calendar.
 * Built by DetailChartHistoryService from data the controllers already load.
 */
public record ChartHistoryViewDTO(
        Board board,
        List<HitSection> sections,
        Calendar calendar) {

    public boolean isEmpty() {
        return board.first() == null;
    }

    /** Target of the first scoreboard cell, the section shown when the tab opens. */
    public String firstTarget() {
        BoardCell first = board.first();
        return first == null ? null : first.target();
    }

    /**
     * Overview scoreboard: one column per chart with entries (Weekly, Seasonal, Yearly, Hot 100, Cuntdown, TRL),
     * one row per kind (songs, albums), each cell opening that chart's section on that kind.
     */
    public record Board(List<BoardColumn> columns, List<BoardRow> rows) {
        /** The first charted cell, active when the tab opens. */
        public BoardCell first() {
            return rows.stream().flatMap(row -> row.cells().stream()).filter(BoardCell::isCharted).findFirst().orElse(null);
        }
    }

    /** tone: the chart's identity colour (weekly, seasonal, yearly, bb, pc or trl), as on the Charts pages. */
    public record BoardColumn(String key, String name, String tone) {
    }

    /** view: songs or albums (the section switch a cell opens); label: Songs, Albums, This album, Its songs, This song. */
    public record BoardRow(String view, String label, List<BoardCell> cells) {
    }

    /**
     * One chart in one row. key: chart + "-" + view (kept in the URL); target: the section it opens (weekly, bb, pc,
     * trl or calendar). headline: the big count (songs / albums charted, or the item's own time on the chart);
     * total: all their time on the chart; peakItems / peakTime: how many reached the best peak and their time there
     * added up; peakLabel: the same in words. total, peakItems and peakTime are null when there is nothing to add.
     * emptyLabel: why an empty cell has nothing ("No album chart", "Not charted"); null when charted.
     */
    public record BoardCell(String key, String chart, String tone, String target, String view,
                            int bestPeak, BoardStat headline, BoardStat total,
                            BoardStat peakItems, BoardStat peakTime, String peakLabel, String emptyLabel) {
        public boolean isCharted() {
            return emptyLabel == null;
        }

        public boolean isNumberOne() {
            return bestPeak == 1;
        }
    }

    /** One count of a cell, value in bold between the words: ("", "12", "weeks"), ("Winter", "2024", ""). */
    public record BoardStat(String before, String value, String after) {
    }

    /**
     * Card grid of one run chart. unit: "wks" or "days"; songScale / albumScale: the chart's size, used to
     * draw the run bars; periodHref: link pattern for a run box, "{key}" replaced by the run's period key.
     */
    public record HitSection(String key, String title, String unit, int songScale, int albumScale,
                             String periodHref, List<HitCard> songs, List<HitCard> albums) {
        public boolean hasBoth() {
            return !songs.isEmpty() && !albums.isEmpty();
        }

        public String firstView() {
            return songs.isEmpty() ? "albums" : "songs";
        }
    }

    /**
     * One charted song or album. sub / subHref: secondary line under the name (feat. on X, by group; null otherwise);
     * releaseLabel: release date, shown with the debut and peak dates (null when unknown);
     * coverUrl / fallbackUrl: thumbnail and the one tried when it fails to load (songs: album art, then the song's own),
     * null when there is none (the generic cover shows); runUrl: JSON run endpoint.
     */
    public record HitCard(String kind, Integer id, String name, String href, String sub, String subHref,
                          String coverUrl, String fallbackUrl,
                          int peak, int total, Integer atPeak, String releaseLabel,
                          String debutLabel, String debutHref, String peakLabel, String peakHref,
                          String runUrl, List<String> breakdown) {
        public boolean isNumberOne() {
            return peak == 1;
        }

        public boolean hasBreakdown() {
            return breakdown != null && !breakdown.isEmpty();
        }
    }

    /** Seasonal + yearly calendar, one grid per view (songs / albums). */
    public record Calendar(CalendarGrid songs, CalendarGrid albums) {
        public boolean isPresent() {
            return songs != null || albums != null;
        }

        public boolean hasBoth() {
            return songs != null && albums != null;
        }

        public String firstView() {
            return songs != null ? "songs" : "albums";
        }
    }

    /** selectedId: the cell selected when the view opens (best placement, most recent on ties). */
    public record CalendarGrid(String view, List<CalendarYear> years, String selectedId,
                               int seasonsCharted, int numberOnes) {
    }

    /** Five cells: Winter, Spring, Summer, Fall, Year-end. */
    public record CalendarYear(int year, List<CalendarCell> cells) {
    }

    /**
     * kind: season or year; band: one, top5, top10, rest or none (empty cell); items sorted best first.
     */
    public record CalendarCell(String id, String label, String kind, String chartHref, String band,
                               List<CalendarItem> items) {
        public boolean isCharted() {
            return !items.isEmpty();
        }

        public CalendarItem best() {
            return items.isEmpty() ? null : items.get(0);
        }

        public int more() {
            return Math.max(0, items.size() - 1);
        }
    }

    /** note: "feat. on X" / "by X" when the entry comes from a featured song or a group. */
    public record CalendarItem(String name, String href, int position, String note) {
        public boolean isNumberOne() {
            return position == 1;
        }
    }
}
