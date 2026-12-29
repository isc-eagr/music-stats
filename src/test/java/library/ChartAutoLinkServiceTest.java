package library;

import library.service.BillboardHot100Service;
import library.service.ChartAutoLinkService;
import library.service.ChartAutoLinkService.AutoLink;
import library.service.SongLinkService;
import library.service.TrlService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ChartAutoLinkServiceTest {

    private TestDatabaseSupport db;
    private ChartAutoLinkService service;

    @BeforeEach
    void setUp() {
        db = TestDatabaseSupport.create();
        service = new ChartAutoLinkService(db.jdbcTemplate, new SongLinkService(db.jdbcTemplate), new TrlService(db.jdbcTemplate),
                new BillboardHot100Service(db.jdbcTemplate, db.jdbcTemplate.getDataSource()));
        db.jdbcTemplate.update("INSERT INTO Artist (id, name) VALUES (900, 'Banda MS'), (901, 'Tinchy Stryder'), (902, 'Missy Elliott')");
        db.jdbcTemplate.update("""
                INSERT INTO Song (id, artist_id, name) VALUES
                    (900, 900, 'Cahuates, Pistaches'), (901, 901, 'Never Leave You (Feat. Amelle)'), (902, 902, 'Teary Eyed')
                """);
    }

    @AfterEach
    void tearDown() {
        db.close();
    }

    private void cuntdown(int id, String date, String artist, String title) {
        db.jdbcTemplate.update("INSERT INTO vatos_cuntdown_entry (id, chart_date, position, artist_name, song_title) VALUES (?, ?, 1, ?, ?)",
                id, date, artist, title);
    }

    private Map<String, Object> row(String sql, Object... args) {
        return db.jdbcTemplate.queryForMap(sql, args);
    }

    @Test
    void cuntdownMatchesAreListedWithTheOnesToCheckFirstAndNothingIsSavedYet() {
        cuntdown(900, "2009-01-01", "Banda MS", "Cahuates Pistaches");
        cuntdown(901, "2009-01-02", "banda ms", "cahuates pistaches");
        cuntdown(902, "2009-01-01", "Tinchy Stryder ft Amelle", "Never Leave You");
        cuntdown(903, "2009-01-01", "Missy Elliot", "Teary Eyed");
        cuntdown(904, "2009-01-01", "Nobody", "Not In The Library");

        List<AutoLink> links = service.findCuntdownLinks();

        assertThat(links).extracting(AutoLink::matchedTitle)
                .containsExactly("Teary Eyed", "Cahuates, Pistaches", "Never Leave You (Feat. Amelle)");
        assertThat(links).extracting(AutoLink::loose).containsExactly(true, false, false);
        assertThat(links).extracting(AutoLink::appearances).containsExactly(1, 2, 1);
        assertThat(db.jdbcTemplate.queryForObject("SELECT COUNT(*) FROM vatos_cuntdown_entry WHERE song_id IS NULL", Integer.class)).isEqualTo(5);
    }

    @Test
    void onlyTheKeptCuntdownMatchesAreLinkedAndTakeTheLibraryNames() {
        cuntdown(900, "2009-01-01", "Banda MS", "Cahuates Pistaches");
        cuntdown(901, "2009-01-02", "banda ms", "cahuates pistaches");
        cuntdown(902, "2009-01-01", "Tinchy Stryder ft Amelle", "Never Leave You");

        int linked = service.linkCuntdown(List.of("banda ms||cahuates pistaches", "made up||key"));

        assertThat(linked).isEqualTo(1);
        for (int id : new int[] {900, 901}) {
            assertThat(row("SELECT song_id, artist_name, song_title FROM vatos_cuntdown_entry WHERE id = ?", id))
                    .containsEntry("song_id", 900).containsEntry("artist_name", "Banda MS").containsEntry("song_title", "Cahuates, Pistaches");
        }
        assertThat(row("SELECT song_id, artist_name FROM vatos_cuntdown_entry WHERE id = 902"))
                .containsEntry("song_id", null).containsEntry("artist_name", "Tinchy Stryder ft Amelle");
    }

    @Test
    void equallyGoodSongsLinkOnlyWhenTheyAreVersionsOfOneSong() {
        db.jdbcTemplate.update("INSERT INTO Song (id, artist_id, name, release_date) VALUES (903, 900, 'El Mechón', '2012-01-01'), (904, 900, 'El Mechón', '2010-01-01')");
        cuntdown(900, "2009-01-01", "Banda MS", "El Mechon");

        assertThat(service.findCuntdownLinks()).isEmpty();

        db.jdbcTemplate.update("INSERT INTO song_link_group (id, created_at, updated_at) VALUES (90, '2024', '2024')");
        db.jdbcTemplate.update("INSERT INTO song_link_group_member (group_id, song_id, created_at) VALUES (90, 903, '2024'), (90, 904, '2024')");

        assertThat(service.linkCuntdown(List.of("banda ms||el mechon"))).isEqualTo(1);
        assertThat(row("SELECT song_id FROM vatos_cuntdown_entry WHERE id = 900")).containsEntry("song_id", 904);
    }

    @Test
    void hot100LinksEveryWeekOfTheKeptSongsAndRebuildsTheirRuns() {
        db.jdbcTemplate.update("INSERT INTO Song (id, artist_id, name) VALUES (905, 901, 'Number 1')");
        db.jdbcTemplate.update("""
                INSERT INTO billboard_hot100_entry (id, chart_date, position, artist_name, song_title, peak_position, weeks_on_chart) VALUES
                    (900, '2009-01-03', 9, 'Tinchy Stryder Featuring Amelle', 'Never Leave You', 9, 1),
                    (901, '2009-01-10', 4, 'TINCHY STRYDER Featuring Amelle', 'Never Leave You', 4, 2),
                    (902, '2009-01-03', 20, 'Tinchy Stryder', 'Number One', 20, 1)
                """);
        // The run table has one row per song, whatever the case of the names
        db.jdbcTemplate.update("""
                INSERT INTO billboard_hot100_debut (id, identity_key, artist_name, song_title, weeks_on_chart) VALUES
                    (900, 'raw:tinchy stryder featuring amelle||never leave you', 'Tinchy Stryder Featuring Amelle', 'Never Leave You', 2),
                    (902, 'raw:tinchy stryder||number one', 'Tinchy Stryder', 'Number One', 1)
                """);

        List<AutoLink> links = service.findHot100Links();

        assertThat(links).extracting(AutoLink::matchedTitle).containsExactly("Never Leave You (Feat. Amelle)", "Number 1");
        assertThat(links).extracting(AutoLink::appearances).containsExactly(2, 1);
        assertThat(service.linkHot100(List.of(links.getFirst().key()))).isEqualTo(1);
        assertThat(db.jdbcTemplate.queryForList("SELECT song_id FROM billboard_hot100_entry WHERE id >= 900 ORDER BY id", Integer.class))
                .containsExactly(901, 901, null);
        assertThat(row("SELECT song_title, weeks_on_chart, peak_position, debut_week FROM billboard_hot100_debut WHERE song_id = 901"))
                .containsEntry("song_title", "Never Leave You (Feat. Amelle)").containsEntry("weeks_on_chart", 2)
                .containsEntry("peak_position", 4).containsEntry("debut_week", "2009-01-03");
        assertThat(service.findHot100Links()).extracting(AutoLink::matchedTitle).containsExactly("Number 1");
    }

    @Test
    void trlLinksChartEntriesToTheirSongAndTheSongToTheLibrary() {
        db.jdbcTemplate.update("""
                INSERT INTO trl_debut (id, artist_name, song_title, days_on_countdown) VALUES
                    (900, 'Tinchy Stryder f/ Amelle', 'Never Leave You', 12), (901, 'Tinchy Stryder', 'Never Leave You!', 3)
                """);
        db.jdbcTemplate.update("""
                INSERT INTO trl_chart_entry (id, chart_date, position, artist_name, song_title)
                VALUES (900, '2009-01-01', 1, 'Tinchy Strider f/ Amelle', 'Never Leave You')
                """);

        List<AutoLink> links = service.findTrlLinks();

        assertThat(links).extracting(AutoLink::key).containsExactly("entry:tinchy strider f/ amelle||never leave you", "song:900");
        assertThat(links).extracting(AutoLink::target).containsExactly("TRL songs", "Library");
        assertThat(service.linkTrl(links.stream().map(AutoLink::key).toList())).isEqualTo(2);
        assertThat(row("SELECT song_id, artist_name, song_title FROM trl_debut WHERE id = 900"))
                .containsEntry("song_id", 901).containsEntry("artist_name", "Tinchy Stryder").containsEntry("song_title", "Never Leave You (Feat. Amelle)");
        assertThat(row("SELECT debut_id, artist_name, song_title FROM trl_chart_entry WHERE id = 900"))
                .containsEntry("debut_id", 900).containsEntry("artist_name", "Tinchy Stryder").containsEntry("song_title", "Never Leave You (Feat. Amelle)");
        assertThat(row("SELECT song_id FROM trl_debut WHERE id = 901")).containsEntry("song_id", null);
    }
}
