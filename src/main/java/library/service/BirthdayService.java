package library.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.LocalDate;
import java.time.Month;
import java.time.Year;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

/** Artists' birthdays (men and women) for the home page: who was born today, the next one coming up, and everyone a few days either side. */
@Service
public class BirthdayService {
    private static final int FEMALE = 1, MALE = 2;
    /** The strip covers this many days back and ahead of today, and shows at most MAX artists (the most played). */
    public static final int BEFORE = 7, AFTER = 14, MAX = 14;
    private static final DateTimeFormatter DISPLAY_DATE = DateTimeFormatter.ofPattern("dd/MM/yyyy");
    private static final DateTimeFormatter DISPLAY_DAY = DateTimeFormatter.ofPattern("dd/MM");

    private final JdbcTemplate jdbcTemplate;
    private final Clock clock;

    @Autowired
    public BirthdayService(JdbcTemplate jdbcTemplate) {
        this(jdbcTemplate, Clock.system(ZoneId.of("America/Mexico_City")));
    }

    public BirthdayService(JdbcTemplate jdbcTemplate, Clock clock) {
        this.jdbcTemplate = jdbcTemplate;
        this.clock = clock;
    }

    /** Only men and women with a full birth date and at least one play count (the 13/02/2005 bulk load is left out). */
    public Birthdays getBirthdays() {
        LocalDate today = LocalDate.now(clock);
        List<Birthday> all = new ArrayList<>();
        jdbcTemplate.query("""
                SELECT ar.id, ar.name, ar.gender_id, ar.birth_date, ar.death_date, COUNT(p.id) AS plays
                FROM Artist ar
                JOIN Song s ON s.artist_id = ar.id
                JOIN Play p ON p.song_id = s.id
                WHERE ar.gender_id IN (?, ?) AND ar.birth_date IS NOT NULL AND p.play_date IS NOT NULL
                  AND p.play_date NOT LIKE ?
                GROUP BY ar.id, ar.name, ar.gender_id, ar.birth_date, ar.death_date""", rs -> {
            LocalDate born = parseDay(rs.getString("birth_date"));
            if (born == null || born.isAfter(today)) return;
            boolean deceased = parseDay(rs.getString("death_date")) != null;
            int id = rs.getInt("id");
            String gender = rs.getInt("gender_id") == MALE ? "male" : "female";
            // The nearest birthday to today, whether it already happened or is coming up
            LocalDate nearest = null;
            for (int year = today.getYear() - 1; year <= today.getYear() + 1; year++) {
                LocalDate candidate = birthdayIn(born, year);
                if (nearest == null || Math.abs(ChronoUnit.DAYS.between(today, candidate)) < Math.abs(ChronoUnit.DAYS.between(today, nearest))) {
                    nearest = candidate;
                }
            }
            LocalDate upcoming = birthdayIn(born, today.getYear());
            if (!upcoming.isAfter(today)) upcoming = birthdayIn(born, today.getYear() + 1);
            all.add(birthday(id, rs.getString("name"), gender, born, deceased, rs.getLong("plays"), nearest, today));
            all.add(birthday(id, rs.getString("name"), gender, born, deceased, rs.getLong("plays"), upcoming, today));
        }, FEMALE, MALE, MaleFunFactsService.EXCLUDED_DAY + "%");
        Comparator<Birthday> byDay = Comparator.comparingLong(Birthday::daysAway).thenComparing(Comparator.comparingLong(Birthday::plays).reversed())
                .thenComparing(Birthday::name);
        List<Birthday> todays = all.stream().filter(b -> b.daysAway() == 0).distinct().sorted(byDay).toList();
        Birthday next = todays.isEmpty() ? all.stream().filter(b -> b.daysAway() > 0).min(byDay).orElse(null) : null;
        List<Birthday> around = all.stream().filter(b -> b.daysAway() >= -BEFORE && b.daysAway() <= AFTER).distinct()
                .sorted(Comparator.comparingLong(Birthday::plays).reversed().thenComparing(Birthday::name)).limit(MAX)
                .sorted(byDay).toList();
        return new Birthdays(todays, next, around);
    }

    private static Birthday birthday(int id, String name, String gender, LocalDate born, boolean deceased, long plays, LocalDate on, LocalDate today) {
        long away = ChronoUnit.DAYS.between(today, on);
        int age = on.getYear() - born.getYear();
        String ageText = deceased ? "would have turned " + age : away < 0 ? "turned " + age : away == 0 ? "turns " + age + " today" : "turns " + age;
        String when = away == 0 ? "Today" : away == 1 ? "Tomorrow" : away == -1 ? "Yesterday" : away > 0 ? "In " + away + " days" : (-away) + " days ago";
        return new Birthday(name, gender, "/artists/" + id, "/artists/" + id + "/image?thumbnail=true", born.format(DISPLAY_DATE),
                on.format(DISPLAY_DAY), age, ageText, when, away, plays, String.format("%,d", plays), deceased);
    }

    /** 29/02 birthdays fall on 28/02 in other years. */
    private static LocalDate birthdayIn(LocalDate born, int year) {
        return born.getMonth() == Month.FEBRUARY && born.getDayOfMonth() == 29 && !Year.isLeap(year)
                ? LocalDate.of(year, 2, 28) : born.withYear(year);
    }

    /** A full yyyy-MM-dd date, or null for blanks and partial dates. */
    private static LocalDate parseDay(String value) {
        if (value == null || value.length() < 10) return null;
        try {
            return LocalDate.parse(value.substring(0, 10));
        } catch (DateTimeParseException e) {
            return null;
        }
    }

    /** gender is "male" or "female". */
    public record Birthday(String name, String gender, String href, String imageUrl, String born, String day, int age, String ageText, String when,
                           long daysAway, long plays, String playsLabel, boolean deceased) {}
    /** next is only set when nobody was born today. */
    public record Birthdays(List<Birthday> today, Birthday next, List<Birthday> around) {
        public boolean isEmpty() { return today.isEmpty() && next == null && around.isEmpty(); }
    }
}
