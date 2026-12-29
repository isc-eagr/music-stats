package library;

import library.dto.YearCardDTO;
import library.service.YearService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** Seed plays, all in 2024: Bidi Bidi (1) 3, No Me Queda Mas (2) 1, Titi (3) 5, Standalone Jam (5) 2, Old Hit (8) 1. */
class YearServiceTest {

    private TestDatabaseSupport db;
    private YearService service;

    @BeforeEach
    void setUp() {
        db = TestDatabaseSupport.create();
        service = new YearService(db.jdbcTemplate);
    }

    @AfterEach
    void tearDown() {
        db.close();
    }

    @Test
    void listenYearsAddUpTheirPlaysAndKeepEmptyYears() {
        db.jdbcTemplate.update("INSERT INTO Play (id, artist, song, play_date, song_id, account) "
                + "VALUES (100, 'Selena', 'Bidi Bidi Bom Bom', '2021-06-01 10:00:00', 1, 'vatito')");

        List<YearCardDTO> years = service.getListenYears("year", "asc");
        assertThat(years).extracting(YearCardDTO::getYear).containsExactly(2021, 2022, 2023, 2024);
        assertThat(years.get(1).getPlayCount()).isZero();
        assertThat(years.get(1).getTopArtistId()).isNull();

        YearCardDTO year = years.getLast();
        assertThat(year.getPlayCount()).isEqualTo(12);
        assertThat(year.getVatitoPlayCount()).isEqualTo(8);
        assertThat(year.getRobertloverPlayCount()).isEqualTo(4);
        assertThat(List.of(year.getSongCount(), year.getMaleCount(), year.getFemaleCount())).containsExactly(5, 2, 3);
        assertThat(List.of(year.getArtistCount(), year.getMaleArtistCount(), year.getFemaleArtistCount())).containsExactly(3, 2, 1);
        assertThat(List.of(year.getAlbumCount(), year.getMaleAlbumCount(), year.getFemaleAlbumCount())).containsExactly(3, 2, 1);
        assertThat(List.of(year.getMalePlayCount(), year.getFemalePlayCount())).containsExactly(6, 6);
        assertThat(year.getTopArtistName()).isEqualTo("Selena");
        assertThat(year.getTopAlbumName()).isEqualTo("Un Verano Sin Ti");
        assertThat(year.getTopAlbumArtistName()).isEqualTo("Bad Bunny");
        assertThat(year.getTopSongName()).isEqualTo("Titi Me Pregunto");
        assertThat(year.getTopSongGenderId()).isEqualTo(1);
    }

    @Test
    void releaseYearsGoByTheSongThenTheAlbumAndCountTheirOwnAlbums() {
        List<YearCardDTO> years = service.getReleaseYears("plays", "desc");
        assertThat(years).extracting(YearCardDTO::getYear).containsExactly(2022, 1994, 1995, 1975);

        YearCardDTO amorProhibido = years.get(1);
        assertThat(amorProhibido.getPlayCount()).isEqualTo(4);
        assertThat(amorProhibido.getTimeListened()).isEqualTo(3 * 210 + 200);
        assertThat(amorProhibido.getAlbumCount()).isEqualTo(1);
        assertThat(amorProhibido.getTopSongName()).isEqualTo("Bidi Bidi Bom Bom");
        // Standalone Jam is not on any album
        assertThat(years.get(2).getAlbumCount()).isZero();
        assertThat(years.get(2).getTopAlbumId()).isNull();
    }

    @Test
    void releaseYearsSortByTheShareShownWithTiesInTheSortDirection() {
        assertThat(service.getReleaseYears("maleartistpct", "desc")).extracting(YearCardDTO::getYear)
                .containsExactly(2022, 1975, 1995, 1994);
        assertThat(service.getReleaseYears("maleartistpct", "asc")).extracting(YearCardDTO::getYear)
                .containsExactly(1994, 1995, 1975, 2022);
    }
}
