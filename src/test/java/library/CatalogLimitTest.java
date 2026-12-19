package library;

import library.dto.CatalogBreakdownCounts;
import library.util.CatalogLimit;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

/** "First N items" limit of the Artists, Albums and Songs lists. */
class CatalogLimitTest {

    private record Row(Integer gender, Integer genre, Integer ethnicity, Integer language, String country) {
    }

    @Test
    void normalizeTreatsMissingOrNonPositiveAsNoLimitAndCapsHugeValues() {
        assertThat(CatalogLimit.normalize(null)).isNull();
        assertThat(CatalogLimit.normalize(0)).isNull();
        assertThat(CatalogLimit.normalize(-5)).isNull();
        assertThat(CatalogLimit.normalize(50)).isEqualTo(50);
        assertThat(CatalogLimit.normalize(1_000_000)).isEqualTo(CatalogLimit.MAX);
    }

    @Test
    void totalsAreCappedAndOnlyARealCutRecountsTheTiles() {
        assertThat(CatalogLimit.capTotal(300, null)).isEqualTo(300);
        assertThat(CatalogLimit.capTotal(300, 50)).isEqualTo(50);
        assertThat(CatalogLimit.capTotal(30, 50)).isEqualTo(30);
        assertThat(CatalogLimit.cuts(50, 300)).isTrue();
        assertThat(CatalogLimit.cuts(50, 50)).isFalse();
        assertThat(CatalogLimit.cuts(null, 300)).isFalse();
    }

    @Test
    void pagesStopAtTheLimit() {
        List<Integer> page = List.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
        assertThat(CatalogLimit.trimPage(page, 0, 10, null)).isSameAs(page);
        assertThat(CatalogLimit.trimPage(page, 0, 10, 25)).isSameAs(page);
        assertThat(CatalogLimit.trimPage(page, 2, 10, 25)).containsExactly(1, 2, 3, 4, 5);
        assertThat(CatalogLimit.trimPage(page, 3, 10, 25)).isEmpty();
        assertThat(CatalogLimit.trimPage(page, 0, 10, 3)).containsExactly(1, 2, 3);
    }

    @Test
    void tilesAreCountedFromTheLoadedRowsWithUnknownsAndBlankCountries() {
        List<Row> rows = List.of(
                new Row(2, 10, 1, 5, "Mexico"),
                new Row(2, 10, null, 5, " Mexico "),
                new Row(1, 11, 1, null, ""));

        CatalogBreakdownCounts counts = CatalogLimit.countBreakdowns(rows,
                Row::gender, Row::genre, Row::ethnicity, Row::language, Row::country);

        assertThat(counts.gender()).containsEntry(2, 2L).containsEntry(1, 1L);
        assertThat(counts.genre()).containsEntry(10, 2L).containsEntry(11, 1L);
        assertThat(counts.ethnicity()).containsEntry(1, 2L).containsEntry(null, 1L);
        assertThat(counts.language()).containsEntry(5, 2L).containsEntry(null, 1L);
        assertThat(counts.country()).containsEntry("Mexico", 2L).containsEntry(null, 1L);
    }
}
