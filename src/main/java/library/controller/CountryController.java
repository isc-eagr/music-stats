package library.controller;

import library.dto.CountryCardDTO;
import library.service.CatalogDetailService;
import library.service.CatalogSliceService;
import library.service.CountryService;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@Controller
@RequestMapping("/countries")
public class CountryController {
    
    private final CountryService countryService;
    private final CatalogSliceService catalogSliceService;
    
    public CountryController(CountryService countryService, CatalogSliceService catalogSliceService) {
        this.countryService = countryService;
        this.catalogSliceService = catalogSliceService;
    }
    
    @GetMapping
    public String listCountries(
            @RequestParam(required = false) String q,
            @RequestParam(defaultValue = "plays") String sortby,
            @RequestParam(defaultValue = "desc") String sortdir,
            @RequestParam(required = false) Integer randomSeed,
            @RequestParam MultiValueMap<String, String> params,
            Model model) {
        
        // Get filtered and sorted countries
        // Other catalogs, gender, release and listen years narrow the list to a slice
        CatalogSliceService.SliceView slice = catalogSliceService.view(CatalogDetailService.Dimension.COUNTRY, "/countries", params);
        List<CountryCardDTO> countries = countryService.getCountries(q, sortby, sortdir, randomSeed, slice.filters());

        long totalCount = slice.filtered() ? countries.size() : countryService.countCountries(q);
        
        // Add data to model
        model.addAttribute("currentSection", "countries");
        model.addAttribute("countries", countries);
        model.addAttribute("slice", slice);
        model.addAttribute("totalCount", totalCount);
        model.addAttribute("startIndex", totalCount > 0 ? 1 : 0);
        model.addAttribute("endIndex", totalCount);
        
        // Add filter values to maintain state
        model.addAttribute("searchQuery", q);
        model.addAttribute("sortBy", sortby);
        model.addAttribute("sortDir", sortdir);
        
        return "countries/list";
    }
    
    /**
     * API endpoint to get all distinct countries for dropdowns.
     */
    @GetMapping("/api/list")
    @ResponseBody
    public java.util.List<String> listCountriesApi() {
        return countryService.getAllCountriesSimple();
    }
}
