package library;

import library.dto.CountryCardDTO;
import library.service.CatalogDetailService;
import library.service.CatalogFilters;
import library.service.CatalogSliceService;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.junit.jupiter.api.Test;
import org.thymeleaf.context.Context;
import org.thymeleaf.context.IExpressionContext;
import org.thymeleaf.linkbuilder.StandardLinkBuilder;
import org.thymeleaf.spring6.SpringTemplateEngine;
import org.thymeleaf.templatemode.TemplateMode;
import org.thymeleaf.templateresolver.ClassLoaderTemplateResolver;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Renders the secondary catalog table (Countries, Genres, ...) with the app's expression engine:
 * pinned columns, plain ranks, male-share colors, share-of-total columns and the totals row must line up.
 */
class CatalogListTableRenderTest {

    @Test
    void metricTableRendersSplitBarsRanksLeanColorsAndTotals() {
        CountryCardDTO mexico = country("Mexico", 900, 300);
        CountryCardDTO colombia = country("Colombia", 200, 600);

        Document doc = render(List.of(mexico, colombia), "plays");
        Element table = doc.selectFirst("#catalogListTable");
        assertThat(table).isNotNull();

        int headerCells = table.select("thead tr:last-child th").size();
        assertThat(table.select("thead tr")).describedAs("one header row, no group bands").hasSize(1);
        for (Element row : table.select("tbody tr")) {
            assertThat(row.select("td")).hasSize(headerCells);
        }
        assertThat(table.select("tfoot tr td")).hasSize(headerCells);

        // Ranks are plain numbers, no gold / silver / bronze for the top three
        assertThat(table.select("tbody td[data-col=rank]").eachText()).containsExactly("1", "2");
        assertThat(table.select("tbody td[data-col=rank]").eachAttr("class")).allMatch(c -> c.equals("rank-col pin-rank"));
        assertThat(table.select("tbody tr").get(0).select("td.male-lean")).isNotEmpty();
        assertThat(table.select("tbody tr").get(1).select("td.female-lean")).isNotEmpty();
        List<String> cols = table.select("thead tr.cl-head-row th").eachAttr("data-col");
        assertThat(cols).describedAs("every count right before its percentage").containsExactly(
                "rank", "name",
                "artists", "shareartists", "albums", "sharealbums", "songs", "sharesongs",
                "plays", "shareplays", "primary", "legacy", "time", "sharetime",
                "mcartists", "maleartist", "mcalbums", "malealbum", "mcsongs", "malesong",
                "mcplays", "maleplay", "mctime", "maletime",
                "wdays", "wweeks", "wmonths", "wseasons", "wyears", "wdecades");
        assertThat(table.select("[data-col^=top]")).describedAs("Number ones columns are gone").isEmpty();
        // Headers name themselves now that the group bands are gone
        assertThat(table.selectFirst("thead th[data-col=mcartists]").text()).startsWith("Male artists");
        assertThat(table.selectFirst("thead th[data-col=maleplay]").text()).startsWith("Male plays %");
        assertThat(table.selectFirst("thead th[data-col=wyears]").text()).startsWith("Won years");
        // The gender split bar sits under the name, as on the detail pages
        Element split = table.select("tbody tr").get(0).selectFirst("td[data-col=name] .cl-split");
        assertThat(split).isNotNull();
        assertThat(split.attr("data-split-plays")).isEqualTo("900,300,0");
        assertThat(split.attr("data-split-artists")).isEqualTo("7,3,0");
        assertThat(split.select(".cl-split i")).hasSize(3);
        Element mexicoRow = table.select("tbody tr").get(0);
        assertThat(mexicoRow.selectFirst("td[data-col=mcplays]").text()).isEqualTo("900");
        assertThat(mexicoRow.selectFirst("td[data-col=mcartists]").text()).isEqualTo("7");
        assertThat(mexicoRow.selectFirst("td[data-col=mctime]").attr("data-seconds")).isEqualTo("0");
        assertThat(table.selectFirst("thead th[data-col=mcplays]").attr("data-sort-key")).isEqualTo("maleplays");
        assertThat(table.selectFirst("tfoot td[data-col=mcplays]").attr("data-total")).isEqualTo("sum");
        assertThat(table.select("tfoot td[data-col=name] .cl-split")).hasSize(1);
        // Show buttons: All or one measure's columns (Plays to start), the bar length only matters with a measure
        assertThat(doc.select(".cl-split-controls [data-split-measure]").eachAttr("data-split-measure"))
                .containsExactly("all", "artists", "albums", "songs", "plays", "time");
        assertThat(doc.select(".cl-split-controls [data-split-measure][aria-pressed=true]").attr("data-split-measure")).isEqualTo("plays");
        assertThat(doc.select("[data-split-scales]")).hasSize(1);
        assertThat(doc.select(".cl-split-controls [data-split-scale]").eachAttr("data-split-scale"))
                .containsExactly("share", "volume");
        for (String source : List.of("artists", "albums", "songs", "plays", "time")) {
            Element header = table.selectFirst("thead th[data-col=share" + source + "]");
            assertThat(header).isNotNull();
            assertThat(header.attr("data-sort-key")).describedAs("share sorts like its count").isEqualTo(source);
            assertThat(table.select("tbody td[data-share-of=" + source + "]")).hasSize(2);
            assertThat(table.select("tfoot td[data-share-of=" + source + "]")).hasSize(1);
        }
        assertThat(table.select("tfoot").text()).contains("Total of 2 countries");
    }

    @Test
    void everyCountOpensItsListInANewTab() {
        Element row = render(List.of(country("Puerto Rico", 900, 300)), "plays").selectFirst("#catalogListTable tbody tr");
        for (String col : List.of("artists", "albums", "songs", "plays", "primary", "legacy", "time",
                "mcartists", "mcalbums", "mcsongs", "mcplays", "mctime",
                "wdays", "wweeks", "wmonths", "wseasons", "wyears", "wdecades")) {
            assertThat(row.select("td[data-col=" + col + "] > a.cl-count-link[target=_blank]")).as(col).hasSize(1);
        }
        String pr = "country=Puerto%20Rico&countryMode=includes";
        assertThat(row.selectFirst("td[data-col=artists] a").attr("href")).isEqualTo("/artists?" + pr + "&view=table");
        assertThat(row.selectFirst("td[data-col=plays] a").attr("href"))
                .isEqualTo("/songs?" + pr + "&sortby=plays&sortdir=desc&view=table");
        assertThat(row.selectFirst("td[data-col=legacy] a").attr("href"))
                .isEqualTo("/songs?" + pr + "&account=robertlover&accountMode=includes&sortby=plays&sortdir=desc&view=table");
        assertThat(row.selectFirst("td[data-col=mcalbums] a").attr("href"))
                .isEqualTo("/albums?" + pr + "&gender=2&genderMode=includes&view=table");
        assertThat(row.selectFirst("td[data-col=mcplays] a").text()).isEqualTo("900");
        assertThat(row.selectFirst("td[data-col=wmonths] a").attr("href"))
                .isEqualTo("/months?winningCountry=Puerto%20Rico&winningCountryMode=includes");
    }

    @Test
    void namesOpenTheLibraryPageWithTheSliceAndCountsStayPlainWhenNoListCanShowIt() {
        Element plain = render(List.of(country("Puerto Rico", 900, 300)), "plays").selectFirst("#catalogListTable tbody tr");
        assertThat(plain.selectFirst("td[data-col=name] a").attr("href")).isEqualTo("/library?country=Puerto%20Rico");

        // Release years in a row: the Artists list has no release dates, the others take the range
        Element range = row(slice("2020", "2021"));
        assertThat(range.selectFirst("td[data-col=name] a").attr("href")).isEqualTo("/library?country=Puerto%20Rico&releaseYear=2020&releaseYear=2021");
        assertThat(range.select("td[data-col=artists] a[href], td[data-col=mcartists] a[href]")).isEmpty();
        assertThat(range.selectFirst("td[data-col=songs] a").attr("href"))
                .contains("releaseDateFrom=2020-01-01&releaseDateTo=2021-12-31");
        // With a gap between them no list can show the slice, so only the periods won still open
        Element gap = row(slice("2020", "2022"));
        assertThat(gap.selectFirst("td[data-col=plays] a").text()).isEqualTo("1200");
        assertThat(gap.select("a.cl-count-link[href]")).hasSize(6).allMatch(a -> a.attr("href").contains("winningCountry="));
    }

    private static Element row(CatalogSliceService.SliceView slice) {
        return render(List.of(country("Puerto Rico", 900, 300)), "plays", slice).selectFirst("#catalogListTable tbody tr");
    }

    private static CatalogSliceService.SliceView slice(String... releaseYears) {
        CatalogFilters f = CatalogFilters.from(CatalogDetailService.Dimension.COUNTRY, Map.of("releaseYear", List.of(releaseYears)));
        return new CatalogSliceService.SliceView(f, true, List.of(), "/countries", f.listSuffix(null), f.linkable());
    }

    @Test
    void emptyListKeepsOneFullWidthRowAndNoTotals() {
        Document doc = render(List.of(), "plays");
        Element table = doc.selectFirst("#catalogListTable");
        int headerCells = table.select("thead tr:last-child th").size();

        assertThat(table.select("tbody td")).hasSize(1);
        assertThat(Integer.parseInt(table.selectFirst("tbody td").attr("colspan"))).isEqualTo(headerCells);
        assertThat(table.select("tfoot")).isEmpty();
    }

    private static CountryCardDTO country(String name, int malePlays, int femalePlays) {
        CountryCardDTO dto = new CountryCardDTO();
        dto.setName(name);
        dto.setArtistCount(10);
        dto.setMaleArtistCount(malePlays > femalePlays ? 7 : 3);
        dto.setFemaleArtistCount(malePlays > femalePlays ? 3 : 7);
        dto.setPlayCount(malePlays + femalePlays);
        dto.setMalePlayCount(malePlays);
        dto.setFemalePlayCount(femalePlays);
        dto.setTimeListened(7200L);
        return dto;
    }

    private static Document render(List<CountryCardDTO> items, String sortBy) {
        return render(items, sortBy, null);
    }

    private static Document render(List<CountryCardDTO> items, String sortBy, CatalogSliceService.SliceView slice) {
        ClassLoaderTemplateResolver resolver = new ClassLoaderTemplateResolver();
        resolver.setPrefix("templates/");
        resolver.setSuffix(".html");
        resolver.setTemplateMode(TemplateMode.HTML);
        resolver.setCharacterEncoding("UTF-8");

        SpringTemplateEngine engine = new SpringTemplateEngine();
        engine.setTemplateResolver(resolver);
        // No servlet here: resolve @{/...} links against an empty context path.
        engine.setLinkBuilder(new StandardLinkBuilder() {
            @Override
            protected String computeContextPath(IExpressionContext context, String base, Map<String, Object> parameters) {
                return "";
            }
        });

        Context context = new Context();
        // Fragment parameters left out of the selector are read from variables with the same names.
        context.setVariable("items", items);
        context.setVariable("slice", slice);
        context.setVariable("emptyLabel", "countries");
        context.setVariable("showParent", false);
        context.setVariable("showMalePercentages", true);
        context.setVariable("filterType", "country");
        context.setVariable("valueMode", "name");
        context.setVariable("nameSortKey", "name");
        context.setVariable("nameHeader", "Country");
        context.setVariable("sortBy", sortBy);
        context.setVariable("sortDir", "desc");
        context.setVariable("startIndex", 1);
        String html = engine.process("fragments/catalog-list-table", Set.of("metric-table"), context);
        return Jsoup.parse("<html><body>" + html + "</body></html>");
    }
}
