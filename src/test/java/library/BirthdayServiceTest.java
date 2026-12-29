package library;

import library.service.BirthdayService;
import library.service.BirthdayService.Birthday;
import library.service.BirthdayService.Birthdays;
import org.jsoup.Jsoup;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;
import org.thymeleaf.context.Context;
import org.thymeleaf.spring6.SpringTemplateEngine;
import org.thymeleaf.templateresolver.ClassLoaderTemplateResolver;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.groups.Tuple.tuple;

class BirthdayServiceTest {
    private SingleConnectionDataSource dataSource;
    private JdbcTemplate jdbc;

    @BeforeEach
    void setup() {
        dataSource = new SingleConnectionDataSource("jdbc:sqlite::memory:", true);
        jdbc = new JdbcTemplate(dataSource);
        jdbc.execute("CREATE TABLE Artist (id INTEGER PRIMARY KEY, name TEXT, gender_id INTEGER, birth_date TEXT, death_date TEXT)");
        jdbc.execute("CREATE TABLE Song (id INTEGER PRIMARY KEY, artist_id INTEGER)");
        jdbc.execute("CREATE TABLE Play (id INTEGER PRIMARY KEY, play_date TEXT, song_id INTEGER)");
        jdbc.execute("""
                INSERT INTO Artist VALUES (1, 'Gone', 2, '1998-10-30', '2018-06-18'), (2, 'Soon', 2, '1990-11-02', NULL),
                    (3, 'Past', 2, '1980-10-25', NULL), (4, 'Her', 1, '1990-10-30', NULL), (5, 'Unplayed', 2, '1990-10-31', NULL),
                    (6, 'Partial', 2, '1990', NULL), (7, 'Far', 2, '1990-06-01', NULL), (8, 'Leap', 2, '1992-02-29', NULL),
                    (9, 'OnlyFeb2005', 2, '1990-06-20', NULL), (10, 'Other', 3, '1990-10-30', NULL)""");
        jdbc.execute("INSERT INTO Song VALUES (1, 1), (2, 2), (3, 3), (4, 4), (6, 6), (7, 7), (8, 8), (9, 9), (10, 10)");
        jdbc.execute("""
                INSERT INTO Play (play_date, song_id) VALUES ('2024-01-01 10:00', 1), ('2024-01-01 10:00', 2), ('2024-01-02 10:00', 2),
                    ('2024-01-01 10:00', 3), ('2024-01-01 10:00', 4), ('2024-01-01 10:00', 6), ('2024-01-01 10:00', 7),
                    ('2024-01-01 10:00', 8), ('2005-02-13 04:20', 9), ('2024-01-01 10:00', 10)""");
    }

    @AfterEach
    void cleanup() {
        dataSource.destroy();
    }

    @Test
    void todaysBirthdaysAndTheStripAroundThem() {
        Birthdays birthdays = on("2026-10-30");
        // Men and women only; no plays, other genders and partial birth dates are left out
        assertThat(birthdays.today()).extracting(Birthday::name, Birthday::gender, Birthday::ageText, Birthday::when, Birthday::day, Birthday::playsLabel, Birthday::href)
                .containsExactly(tuple("Gone", "male", "would have turned 28", "Today", "30/10", "1", "/artists/1"),
                        tuple("Her", "female", "turns 36 today", "Today", "30/10", "1", "/artists/4"));
        assertThat(birthdays.next()).isNull();
        assertThat(birthdays.around()).extracting(Birthday::name, Birthday::when, Birthday::ageText)
                .containsExactly(tuple("Past", "5 days ago", "turned 46"), tuple("Gone", "Today", "would have turned 28"),
                        tuple("Her", "Today", "turns 36 today"), tuple("Soon", "In 3 days", "turns 36"));
    }

    @Test
    void nextBirthdayShowsWhenNobodyWasBornToday() {
        Birthdays birthdays = on("2026-10-31");
        assertThat(birthdays.today()).isEmpty();
        assertThat(birthdays.next()).extracting(Birthday::name, Birthday::when, Birthday::age).containsExactly("Soon", "In 2 days", 36);
        assertThat(birthdays.around()).extracting(Birthday::name).containsExactly("Past", "Gone", "Her", "Soon");
        // Nobody in the window: the strip is empty but the next birthday still shows
        Birthdays summer = on("2026-07-15");
        assertThat(summer.around()).isEmpty();
        assertThat(summer.next()).extracting(Birthday::name, Birthday::when).containsExactly("Past", "In 102 days");
        assertThat(summer.isEmpty()).isFalse();
    }

    @Test
    void playsFrom13February2005Count() {
        assertThat(on("2026-06-20").today()).extracting(Birthday::name, Birthday::playsLabel).containsExactly(tuple("OnlyFeb2005", "1"));
    }

    @Test
    void leapDayBirthdaysFallOnTheLastDayOfFebruary() {
        assertThat(on("2027-02-28").today()).extracting(Birthday::name, Birthday::age).containsExactly(tuple("Leap", 35));
        assertThat(on("2028-02-29").today()).extracting(Birthday::name).containsExactly("Leap");
    }

    @Test
    void railShowsTheBirthdaysWithPortraitsNotCircles() {
        var resolver = new ClassLoaderTemplateResolver();
        resolver.setPrefix("templates/");
        resolver.setSuffix(".html");
        var engine = new SpringTemplateEngine();
        engine.setTemplateResolver(resolver);
        var html = engine.process("fragments/birthdays", Set.of("birthdays(b)"),
                new Context(Locale.ENGLISH, Map.of("b", on("2026-10-30"))));
        var document = Jsoup.parse(html);
        assertThat(document.select("aside.bd #bd-heading").text()).isEqualTo("Birthdays");
        assertThat(document.select(".bd-badge").text()).isEqualTo("Today");
        assertThat(document.select(".bd-feature .bd-label").text()).isEqualTo("Born on this day · 30/10");
        assertThat(document.select(".bd-person.is-male .bd-name").text()).isEqualTo("Gone");
        assertThat(document.select(".bd-person.is-female .bd-name").text()).isEqualTo("Her");
        assertThat(document.select(".bd-person .bd-age").eachText()).containsExactly("would have turned 28 today", "turns 36 today");
        assertThat(document.select(".bd-person small").eachText()).containsExactly("1 plays", "1 plays");
        assertThat(document.select(".bd-candles")).isEmpty();
        assertThat(document.select(".bd-around li")).hasSize(4);
        assertThat(document.select(".bd-around li.today b").eachText()).containsExactly("Gone", "Her");
        assertThat(document.select(".bd-around li.is-female b").text()).isEqualTo("Her");
        assertThat(document.select(".bd-around li.past b").text()).isEqualTo("Past");
        assertThat(document.select(".bd-around li").last().select("small").text()).isEqualTo("In 3 days · 02/11 · turns 36");
        assertThat(document.select(".bd-around li").last().select(".bd-plays").text()).isEqualTo("2");
        assertThat(document.select(".bd-portrait img").first().attr("src")).isEqualTo("/artists/1/image?thumbnail=true");
        assertThat(document.select(".bd-around .bd-label").text()).isEqualTo("Around today · 7 days back, 14 ahead");

        var next = Jsoup.parse(engine.process("fragments/birthdays", Set.of("birthdays(b)"),
                new Context(Locale.ENGLISH, Map.of("b", on("2026-10-31")))));
        assertThat(next.select(".bd-feature .bd-label").text()).isEqualTo("Next birthday");
        assertThat(next.select(".bd-badge")).isEmpty();
        assertThat(next.select(".bd-person .bd-name").text()).isEqualTo("Soon");
        assertThat(next.select(".bd-person small").text()).isEqualTo("In 2 days, 02/11 · 2 plays");
    }

    private Birthdays on(String day) {
        return new BirthdayService(jdbc, Clock.fixed(Instant.parse(day + "T18:00:00Z"), ZoneId.of("America/Mexico_City"))).getBirthdays();
    }
}
