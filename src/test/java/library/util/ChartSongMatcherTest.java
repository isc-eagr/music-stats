package library.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class ChartSongMatcherTest {

    /** "Artist | Title" per song; the id is its place in the list, from 1. */
    private static ChartSongMatcher library(String... songs) {
        List<ChartSongMatcher.Song> list = new ArrayList<>();
        for (String song : songs) {
            String[] names = song.split(" \\| ");
            list.add(new ChartSongMatcher.Song(list.size() + 1, names[0], names[1], List.of()));
        }
        return new ChartSongMatcher(list);
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', value = {
            "Banda MS; Cahuates Pistaches; Banda MS | Cahuates, Pistaches",
            "Tinchy Stryder ft Amelle; Never Leave You; Tinchy Stryder | Never Leave You (Feat. Amelle)",
            "Nígga; Te Dejare; Nigga | Te Dejaré",
            "Pink; Who Knew; P!nk | Who Knew",
            "N.E.R.D.; Maybe; N*E*R*D | Maybe",
            "98 Degrees; Because Of You; 98° | Because Of You",
            "Chemical Brothers; Believe; The Chemical Brothers | Believe",
            "Khriz y Angel; Na De Na; Angel y Khriz | Na de Na (feat. Gocho & John Eric)",
            "Paula DeAnda ft The Dey; Walk Away; Paula DeAnda | Walk Away (Remember Me) [Feat. The DEY]",
            "Sean Paul ft Keyshia Cole; Give it up to me; Sean Paul | (When You Gonna) Give It Up to Me [feat. Keyshia Cole]",
            "Amerie; One Thing; Amerie | 1 Thing",
            "Bow Wow ft Ciara; Like U; Bow Wow | Like You (feat. Ciara)",
            "One Republic; Stop & Stare; OneRepublic | Stop and Stare",
            "Destiny's Child; Independent Women (Part 1); Destiny's Child | Independent Women, Pt. I",
            "Eve f/ Alicia Keys; Gangsta Lovin'; Eve | Gangsta Lovin' (feat. Alicia Keys)",
            "Ricky Martin; She Bangs; Ricky Martin | She Bangs (English Version)"})
    void sameSongWrittenAnotherWayMatches(String artist, String title, String song) {
        assertThat(library(song).match(artist, title)).isEqualTo(new ChartSongMatcher.Match(List.of(1), false));
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', value = {
            "Missy Elliot; Teary Eyed; Missy Elliott | Teary Eyed",
            "Lil Wayne; Hustler Muzik; Lil Wayne | Hustler Musik",
            "Bobby Valentino; Slow Down; Bobby V | Slow Down",
            "Pharrell ft Gwen Stefani; Can I Have it Like That?; Pharrell Williams | Can I Have It Like That (feat. Gwen Stefani)",
            "Young Jeezy; Vacation; Jeezy | Vacation",
            "Alexis & Fdo; Aquella Noche; Alexis & Fido | Aquella Noche",
            "Rakim & Ken-Y; Mis Dias Sin Ti; RKM & Ken-Y | Mis Días Sin Ti",
            "Jay-Z & Linkin Park; Numb/Encore; Linkin Park | Numb / Encore (with Jay-Z)"})
    void similarNamesMatchButAreMarkedForReview(String artist, String title, String song) {
        assertThat(library(song).match(artist, title)).isEqualTo(new ChartSongMatcher.Match(List.of(1), true));
    }

    @ParameterizedTest
    @CsvSource(delimiter = ';', value = {
            "Alicia Keys; Unbreakable; Alicia Keys | Unbreakable (Live)",
            "Britney Spears; Boys (Remix); Britney Spears | Boys",
            "Usher; Love In This Club; Usher | Love In This Club, Pt. II",
            "Destiny's Child; Independent Women (Part 1); Destiny's Child | Independent Women, Pt. II",
            "Nick Cannon; Can I Live With You; Nick Cannon | Can't I Live With You",
            "Mario; Just A Friend; Mario | Just a Friend 2002",
            "Fabolous ft Ashanti; Into You; Fabolous | Into You (feat. Tamia)",
            "Christina Milian; Whatever U Want; Christina Aguilera | What a Girl Wants",
            "Kanye West, Gucci Mane & Big Sean; Champions; Kanye West | Champion",
            "R. Kelly f/ Ludacris; Rockstar; N*E*R*D | Rockstar",
            "Missy Elliot; Hustler Muzik; Missy Elliott | Hustler Musik"})
    void anotherSongOrVersionNeverMatches(String artist, String title, String song) {
        assertThat(library(song).match(artist, title)).isNull();
    }

    @Test
    void anArtistTheLibraryHasIsNeverTakenForASimilarName() {
        ChartSongMatcher library = library("Nelly Furtado | Try", "Nelly | Ride Wit Me");

        assertThat(library.match("Nelly", "Try")).isNull();
    }

    @Test
    void theVersionWithTheCreditedGuestWins() {
        ChartSongMatcher library = library("Jason Mraz | Lucky (feat. Emily King)", "Jason Mraz | Lucky (Feat. Colbie Caillat)",
                "Gwen Stefani | Luxurious", "Gwen Stefani | Luxurious (Remix feat. Slim Thug)",
                "Doja Cat | Juicy", "Doja Cat | Juicy (Feat. Tyga)");

        assertThat(library.match("Jason Mraz ft Colbie Caillat", "Lucky").songIds()).containsExactly(2);
        assertThat(library.match("Gwen Stefani ft Slim Thug", "Luxurious").songIds()).containsExactly(4);
        assertThat(library.match("Gwen Stefani", "Luxurious").songIds()).containsExactly(3);
        assertThat(library.match("Doja Cat & Tyga", "Juicy").songIds()).containsExactly(6);
    }

    @Test
    void songsThatFitEquallyWellAreAllReturned() {
        assertThat(library("Coldplay | Lost!", "Coldplay | Lost?").match("Coldplay", "Lost+").songIds()).containsExactly(1, 2);
    }

    @Test
    void missingOrUnreadableNamesMatchNothing() {
        ChartSongMatcher library = library("Selena | Amor Prohibido");

        assertThat(library.match(null, "Amor Prohibido")).isNull();
        assertThat(library.match("Selena", "???")).isNull();
        assertThat(library.match("***", "Amor Prohibido")).isNull();
    }
}
