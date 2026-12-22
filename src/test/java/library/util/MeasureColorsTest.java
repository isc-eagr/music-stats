package library.util;

import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static org.assertj.core.api.Assertions.assertThat;

class MeasureColorsTest {

    @Test
    void eachMeasureHasItsOwnColourAndSubgenreSharesGenre() {
        assertThat(MeasureColors.base("genre")).isEqualTo("#c4b5fd");
        assertThat(MeasureColors.base("subgenre")).isEqualTo("#c4b5fd");
        assertThat(MeasureColors.base("ethnicity")).isEqualTo("#fde047");
        assertThat(MeasureColors.base("language")).isEqualTo("#5eead4");
        assertThat(MeasureColors.base("country")).isEqualTo("#e8c49a");
        assertThat(MeasureColors.base("gender")).isEqualTo(MeasureColors.OTHER);
    }

    @Test
    void shadesFadeFromFullStrengthToTheFloorOverTheCard() {
        assertThat(MeasureColors.shade("genre", 0, 5)).isEqualTo("#c4b5fd");
        // 22% of #c4b5fd over #111114
        assertThat(MeasureColors.shade("genre", 4, 5)).isEqualTo("#383547");
        assertThat(MeasureColors.shade("genre", 9, 5)).isEqualTo(MeasureColors.shade("genre", 4, 5));
        assertThat(MeasureColors.shade("language", 0, 1)).isEqualTo("#5eead4");
        String mid = MeasureColors.shade("country", 2, 5);
        assertThat(mid).isNotEqualTo(MeasureColors.shade("country", 1, 5)).isNotEqualTo(MeasureColors.shade("country", 3, 5));
    }

    @Test
    void cssVariablesMatchTheServerPalette() throws Exception {
        String css = Files.readString(Path.of("src/main/resources/static/css/global.css"));
        for (String measure : new String[] {"genre", "ethnicity", "language", "country"}) {
            assertThat(css).contains("--mc-" + measure + ": " + MeasureColors.base(measure) + ";");
        }
    }
}
