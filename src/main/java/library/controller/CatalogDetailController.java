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
 * Detail pages of the secondary catalogs: /genres/{id}, /subgenres/{id}, /languages/{id}, /ethnicities/{id}, /countries/{name}.
 * Optional filters narrow the page to a slice: other catalogs, gender, release
 * and listen years, several values each (?genre=5&genre=7&gender=2&listenYear=2024).
 */
@Controller
public class CatalogDetailController {

    private final CatalogDetailService catalogDetailService;

    public CatalogDetailController(CatalogDetailService catalogDetailService) {
        this.catalogDetailService = catalogDetailService;
    }

    @GetMapping("/genres/{id}")
    public String genre(@PathVariable String id, @RequestParam MultiValueMap<String, String> params, Model model) {
        return render(Dimension.GENRE, id, params, model);
    }

    @GetMapping("/subgenres/{id}")
    public String subgenre(@PathVariable String id, @RequestParam MultiValueMap<String, String> params, Model model) {
        return render(Dimension.SUBGENRE, id, params, model);
    }

    @GetMapping("/languages/{id}")
    public String language(@PathVariable String id, @RequestParam MultiValueMap<String, String> params, Model model) {
        return render(Dimension.LANGUAGE, id, params, model);
    }

    @GetMapping("/ethnicities/{id}")
    public String ethnicity(@PathVariable String id, @RequestParam MultiValueMap<String, String> params, Model model) {
        return render(Dimension.ETHNICITY, id, params, model);
    }

    @GetMapping("/countries/{name}")
    public String country(@PathVariable String name, @RequestParam MultiValueMap<String, String> params, Model model) {
        return render(Dimension.COUNTRY, name, params, model);
    }

    private String render(Dimension dimension, String key, MultiValueMap<String, String> params, Model model) {
        var detail = catalogDetailService.build(dimension, key, CatalogFilters.from(dimension, params))
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, dimension.label + " not found"));
        model.addAttribute("currentSection", dimension.path);
        model.addAttribute("d", detail);
        return "catalog/detail";
    }
}
