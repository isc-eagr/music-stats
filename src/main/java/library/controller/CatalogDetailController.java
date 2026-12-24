package library.controller;

import library.service.CatalogDetailService;
import library.service.CatalogDetailService.Dimension;
import library.service.CatalogFilters;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.server.ResponseStatusException;

/**
 * The Library page: any combination of catalogs, genders, release and listen years, several values each
 * (/library?genre=5&genre=7&gender=2&listenYear=2024), or the whole library with nothing picked. The page each catalog
 * value used to have (/genres/{id}, /countries/{name}...) redirects there with that value picked, keeping its filters.
 */
@Controller
public class CatalogDetailController {

    private final CatalogDetailService catalogDetailService;

    public CatalogDetailController(CatalogDetailService catalogDetailService) {
        this.catalogDetailService = catalogDetailService;
    }

    @GetMapping(CatalogDetailService.PAGE)
    public String library(@RequestParam MultiValueMap<String, String> params, Model model) {
        var detail = catalogDetailService.build(CatalogFilters.from(null, params));
        // A page about one value lights up its own catalog in the menu
        model.addAttribute("currentSection", detail.about() == null ? "library" : detail.about().path());
        model.addAttribute("d", detail);
        return "catalog/detail";
    }

    @GetMapping("/genres/{id}")
    public String genre(@PathVariable String id, @RequestParam MultiValueMap<String, String> params) {
        return redirect(Dimension.GENRE, id, params);
    }

    @GetMapping("/subgenres/{id}")
    public String subgenre(@PathVariable String id, @RequestParam MultiValueMap<String, String> params) {
        return redirect(Dimension.SUBGENRE, id, params);
    }

    @GetMapping("/languages/{id}")
    public String language(@PathVariable String id, @RequestParam MultiValueMap<String, String> params) {
        return redirect(Dimension.LANGUAGE, id, params);
    }

    @GetMapping("/ethnicities/{id}")
    public String ethnicity(@PathVariable String id, @RequestParam MultiValueMap<String, String> params) {
        return redirect(Dimension.ETHNICITY, id, params);
    }

    @GetMapping("/countries/{name}")
    public String country(@PathVariable String name, @RequestParam MultiValueMap<String, String> params) {
        return redirect(Dimension.COUNTRY, name, params);
    }

    private String redirect(Dimension dimension, String key, MultiValueMap<String, String> params) {
        return "redirect:" + catalogDetailService.pageOf(dimension, key, params)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, dimension.label + " not found"));
    }
}
