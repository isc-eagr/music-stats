package library.service;

import library.dto.CatalogWinningPeriodStatsDTO;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.time.YearMonth;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;
import java.util.function.IntUnaryOperator;
import java.util.function.ObjIntConsumer;

@Service
public class CatalogWinningPeriodService {

    public enum CatalogAttribute {
        COUNTRY("ar.country"),
        ETHNICITY("COALESCE(s.override_ethnicity_id, ar.ethnicity_id)"),
        GENDER("COALESCE(s.override_gender_id, ar.gender_id)"),
        GENRE("COALESCE(s.override_genre_id, COALESCE(al.override_genre_id, ar.genre_id))"),
        LANGUAGE("COALESCE(s.override_language_id, COALESCE(al.override_language_id, ar.language_id))"),
        SUBGENRE("COALESCE(s.override_subgenre_id, COALESCE(al.override_subgenre_id, ar.subgenre_id))");

        private final String expression;

        CatalogAttribute(String expression) {
            this.expression = expression;
        }

        /** The value a song counts for, over the aliases s, ar and al. */
        String expression() {
            return expression;
        }
    }

    private final JdbcTemplate jdbcTemplate;

    public CatalogWinningPeriodService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public static boolean isWinningPeriodSort(String sortBy) {
        if (sortBy == null) {
            return false;
        }

        return switch (sortBy.toLowerCase(Locale.ROOT)) {
            case "winningdays", "winningweeks", "winningmonths",
                 "winningseasons", "winningyears", "winningdecades" -> true;
            default -> false;
        };
    }

    public static int getWinningPeriodCount(CatalogWinningPeriodStatsDTO item, String sortBy) {
        if (item == null || sortBy == null) {
            return 0;
        }

        return switch (sortBy.toLowerCase(Locale.ROOT)) {
            case "winningdays" -> item.getWinningDaysCount();
            case "winningweeks" -> item.getWinningWeeksCount();
            case "winningmonths" -> item.getWinningMonthsCount();
            case "winningseasons" -> item.getWinningSeasonsCount();
            case "winningyears" -> item.getWinningYearsCount();
            case "winningdecades" -> item.getWinningDecadesCount();
            default -> 0;
        };
    }

    public static <T extends CatalogWinningPeriodStatsDTO> void sortByWinningPeriod(
            List<T> items, String sortBy, String sortDir, Function<T, String> nameExtractor) {
        Comparator<T> countComparator = Comparator.comparingInt(item -> getWinningPeriodCount(item, sortBy));
        if ("desc".equalsIgnoreCase(sortDir)) {
            countComparator = countComparator.reversed();
        }

        items.sort(countComparator.thenComparing(
            item -> {
                String name = nameExtractor.apply(item);
                return name != null ? name : "";
            },
            String.CASE_INSENSITIVE_ORDER
        ));
    }

    public <T extends CatalogWinningPeriodStatsDTO> void populateWinningCounts(
            List<T> items, Function<T, ?> keyExtractor, CatalogAttribute attribute) {
        populateWinningCounts(items, keyExtractor, attribute, CatalogFilters.NONE);
    }

    /**
     * Periods each item was #1 counting only the plays inside {@code filters} (a filtered catalog list): the winner of a
     * day is then the value with the most plays among, say, male Spanish plays that day.
     */
    public <T extends CatalogWinningPeriodStatsDTO> void populateWinningCounts(
            List<T> items, Function<T, ?> keyExtractor, CatalogAttribute attribute, CatalogFilters filters) {
        if (items == null || items.isEmpty()) {
            return;
        }

        Map<String, T> itemsByKey = new HashMap<>();
        for (T item : items) {
            item.resetWinningPeriodCounts();

            Object rawKey = keyExtractor.apply(item);
            if (rawKey == null) {
                continue;
            }

            String key = String.valueOf(rawKey);
            if (!key.isBlank()) {
                itemsByKey.putIfAbsent(key, item);
            }
        }

        if (itemsByKey.isEmpty()) {
            return;
        }

        // Song by song, so its details are looked up once and its plays come straight from the index
        String sql = """
            SELECT s.id AS song_id, CAST(%s AS TEXT) AS attr_key,
                   CAST(REPLACE(SUBSTR(p.play_date, 1, 10), '-', '') AS INTEGER) AS play_day
            FROM Song s
            CROSS JOIN Artist ar ON s.artist_id = ar.id
            LEFT JOIN Album al ON s.album_id = al.id
            CROSS JOIN Play p ON p.song_id = s.id
            WHERE p.play_date IS NOT NULL%s
            """.formatted(attribute.expression(), filters.sql());
        Map<Integer, Map<String, Long>> playsByDay = new HashMap<>();   // yyyyMMdd -> value -> plays
        jdbcTemplate.query(sql, rs -> {
            int songId = 0;
            String key = null;
            while (rs.next()) {
                if (rs.getInt("song_id") != songId) {
                    songId = rs.getInt("song_id");
                    key = rs.getString("attr_key");
                }
                if (key != null) {
                    playsByDay.computeIfAbsent(rs.getInt("play_day"), day -> new HashMap<>()).merge(key, 1L, Long::sum);
                }
            }
            return null;
        }, filters.params());
        playsByDay.keySet().removeIf(day -> !isDate(day));

        countWins(playsByDay, day -> day, itemsByKey, CatalogWinningPeriodStatsDTO::setWinningDaysCount);
        countWins(playsByDay, CatalogWinningPeriodService::week, itemsByKey, CatalogWinningPeriodStatsDTO::setWinningWeeksCount);
        countWins(playsByDay, day -> day / 100, itemsByKey, CatalogWinningPeriodStatsDTO::setWinningMonthsCount);
        countWins(playsByDay, CatalogWinningPeriodService::season, itemsByKey, CatalogWinningPeriodStatsDTO::setWinningSeasonsCount);
        countWins(playsByDay, day -> day / 10_000, itemsByKey, CatalogWinningPeriodStatsDTO::setWinningYearsCount);
        countWins(playsByDay, day -> day / 100_000, itemsByKey, CatalogWinningPeriodStatsDTO::setWinningDecadesCount);
    }

    /** Adds the days up per period and counts the periods each item won. */
    private static <T extends CatalogWinningPeriodStatsDTO> void countWins(
            Map<Integer, Map<String, Long>> playsByDay, IntUnaryOperator periodOfDay, Map<String, T> itemsByKey,
            ObjIntConsumer<T> setter) {
        Map<Integer, Map<String, Long>> playsByPeriod = new HashMap<>();
        playsByDay.forEach((day, plays) -> {
            Map<String, Long> total = playsByPeriod.computeIfAbsent(periodOfDay.applyAsInt(day), period -> new HashMap<>());
            plays.forEach((key, count) -> total.merge(key, count, Long::sum));
        });
        Map<String, Integer> wins = new HashMap<>();
        playsByPeriod.values().forEach(plays -> wins.merge(CatalogPeriods.winner(plays), 1, Integer::sum));
        wins.forEach((key, count) -> {
            T item = itemsByKey.get(key);
            if (item != null) {
                setter.accept(item, count);
            }
        });
    }

    private static boolean isDate(int day) {
        int month = day / 100 % 100;
        return month >= 1 && month <= 12 && day % 100 >= 1 && day % 100 <= YearMonth.of(day / 10_000, month).lengthOfMonth();
    }

    /** Year and SQLite's %W week of the day's Monday, so the week that crosses New Year stays whole, as on the Weeks list. */
    private static int week(int day) {
        LocalDate date = LocalDate.of(day / 10_000, day / 100 % 100, day % 100);
        LocalDate monday = date.minusDays(date.getDayOfWeek().getValue() - 1L);
        return monday.getYear() * 100 + (monday.getDayOfYear() + 6) / 7;
    }

    /** Year and season: December opens the next year's winter. */
    private static int season(int day) {
        int month = day / 100 % 100;
        return (day / 10_000 + month / 12) * 10 + month % 12 / 3;
    }
}
