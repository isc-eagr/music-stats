package library;

import library.dto.BreakdownDTO;
import library.dto.CatalogBreakdownCounts;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/** Gender / Genre / Ethnicity / Language / Country tiles on the Artists, Albums and Songs lists. */
class CatalogBreakdownTilesTest {

    @Test
    void tilesResolveNamesAndPutUnknownLast() {
        CatalogBreakdownCounts.Builder counts = new CatalogBreakdownCounts.Builder();
        counts.add(2, 10, 1, 5, "Mexico", 3);
        counts.add(1, 10, null, 5, " Mexico ", 2);
        counts.add(1, 11, 1, 6, "", 1);
        counts.add(null, 99, 1, 5, "United States", 1);

        List<BreakdownDTO> tiles = BreakdownDTO.forCatalog(counts.build(),
                Map.of(1, "Female", 2, "Male"), Map.of(10, "Pop", 11, "Rock"),
                Map.of(1, "Latino"), Map.of(5, "Spanish", 6, "English"));

        assertThat(tiles).extracting(BreakdownDTO::key).containsExactly("gender", "genre", "ethnicity", "language", "country");
        assertThat(tiles).allSatisfy(tile -> assertThat(tile.total()).isEqualTo(7));
        assertThat(tiles.get(0).slices()).containsExactly(
                new BreakdownDTO.Slice("Female", 3, 43),
                new BreakdownDTO.Slice("Male", 3, 43),
                new BreakdownDTO.Slice("Unknown", 1, 14));
        // An id missing from the lookup (99) is Unknown too
        assertThat(tiles.get(1).slices()).containsExactly(
                new BreakdownDTO.Slice("Pop", 5, 71),
                new BreakdownDTO.Slice("Rock", 1, 14),
                new BreakdownDTO.Slice("Unknown", 1, 14));
        // Country names are trimmed before counting; blank counts as Unknown
        assertThat(tiles.get(4).slices()).containsExactly(
                new BreakdownDTO.Slice("Mexico", 5, 71),
                new BreakdownDTO.Slice("United States", 1, 14),
                new BreakdownDTO.Slice("Unknown", 1, 14));
    }

    @Test
    void longTilesGroupTheSmallestValuesUnderOtherAndKeepUnknownLast() {
        CatalogBreakdownCounts.Builder counts = new CatalogBreakdownCounts.Builder();
        for (int i = 1; i <= 10; i++) {
            counts.add(null, null, null, null, "C" + i, 20 - i); // C1 19 ... C10 10
        }
        counts.add(null, null, null, null, null, 5);
        BreakdownDTO country = countryTile(counts);

        // The tooltip list keeps every value; the tile shows 5 + Other + Unknown = MAX_SHOWN
        assertThat(country.total()).isEqualTo(150);
        assertThat(country.slices()).hasSize(11);
        assertThat(country.shown()).containsExactly(
                new BreakdownDTO.Slice("C1", 19, 13),
                new BreakdownDTO.Slice("C2", 18, 12),
                new BreakdownDTO.Slice("C3", 17, 11),
                new BreakdownDTO.Slice("C4", 16, 11),
                new BreakdownDTO.Slice("C5", 15, 10),
                new BreakdownDTO.Slice("Other (5)", 14 + 13 + 12 + 11 + 10, 40, true),
                new BreakdownDTO.Slice("Unknown", 5, 3));
    }

    @Test
    void tilesThatFitShowEveryValue() {
        CatalogBreakdownCounts.Builder counts = new CatalogBreakdownCounts.Builder();
        for (int i = 1; i <= BreakdownDTO.MAX_SHOWN; i++) {
            counts.add(null, null, null, null, "C" + i, 1);
        }
        BreakdownDTO country = countryTile(counts);

        assertThat(country.shown()).isEqualTo(country.slices()).noneMatch(BreakdownDTO.Slice::other);
    }

    private static BreakdownDTO countryTile(CatalogBreakdownCounts.Builder counts) {
        return BreakdownDTO.forCatalog(counts.build(), Map.of(), Map.of(), Map.of(), Map.of()).get(4);
    }

    @Test
    void emptyCountsGiveTilesWithoutSlices() {
        List<BreakdownDTO> tiles = BreakdownDTO.forCatalog(CatalogBreakdownCounts.empty(), Map.of(), Map.of(), Map.of(), Map.of());

        assertThat(tiles).hasSize(5).allSatisfy(tile -> {
            assertThat(tile.total()).isZero();
            assertThat(tile.top()).isNull();
        });
    }
}
