package library.controller;

import library.dto.SubGenreCardDTO;
import library.entity.SubGenre;
import library.service.CatalogDetailService;
import library.service.CatalogSliceService;
import library.service.SubGenreService;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@Controller
@RequestMapping("/subgenres")
public class SubGenreController {
    
    private final SubGenreService subGenreService;
    private final CatalogSliceService catalogSliceService;
    
    public SubGenreController(SubGenreService subGenreService, CatalogSliceService catalogSliceService) {
        this.subGenreService = subGenreService;
        this.catalogSliceService = catalogSliceService;
    }
    
    @GetMapping
    public String listSubGenres(
            @RequestParam(required = false) String q,
            @RequestParam(required = false) Integer parentGenre,
            @RequestParam(defaultValue = "plays") String sortby,
            @RequestParam(defaultValue = "desc") String sortdir,
            @RequestParam(required = false) Integer randomSeed,
            @RequestParam MultiValueMap<String, String> params,
            Model model) {
        
        // Get filtered and sorted subgenres
        // Other catalogs, gender, release and listen years narrow the list to a slice
        CatalogSliceService.SliceView slice = catalogSliceService.view(CatalogDetailService.Dimension.SUBGENRE, "/subgenres", params);
        List<SubGenreCardDTO> subgenres = subGenreService.getSubGenres(q, parentGenre, sortby, sortdir, randomSeed, slice.filters());

        long totalCount = slice.filtered() ? subgenres.size() : subGenreService.countSubGenres(q, parentGenre);
        
        // Add data to model
        model.addAttribute("currentSection", "subgenres");
        model.addAttribute("subgenres", subgenres);
        model.addAttribute("slice", slice);
        model.addAttribute("totalCount", totalCount);
        model.addAttribute("startIndex", totalCount > 0 ? 1 : 0);
        model.addAttribute("endIndex", totalCount);
        
        // Add filter values to maintain state
        model.addAttribute("searchQuery", q);
        model.addAttribute("selectedParentGenre", parentGenre);
        model.addAttribute("sortBy", sortby);
        model.addAttribute("sortDir", sortdir);
        
        // Add filter options
        model.addAttribute("genres", subGenreService.getGenres());
        
        return "subgenres/list";
    }

    @GetMapping("/{id}/image")
    @ResponseBody
    public byte[] getSubGenreImage(@PathVariable Integer id) {
        byte[] image = subGenreService.getSubGenreImage(id);
        return image != null ? image : new byte[0];
    }

    /**
     * API endpoint to get all subgenres for dropdowns.
     */
    @GetMapping("/api/list")
    @ResponseBody
    public java.util.List<java.util.Map<String, Object>> listSubGenresApi() {
        return subGenreService.getAllSubGenresSimple();
    }
    
    @PostMapping("/create")
    @ResponseBody
    public Map<String, Object> createSubGenre(@RequestBody Map<String, Object> payload) {
        try {
            SubGenre subGenre = new SubGenre();
            subGenre.setName((String) payload.get("name"));
            subGenre.setParentGenreId((Integer) payload.get("parentGenreId"));
            SubGenre created = subGenreService.createSubGenre(subGenre);
            Map<String, Object> response = new java.util.HashMap<>();
            response.put("id", created.getId());
            response.put("name", created.getName());
            return response;
        } catch (Exception e) {
            e.printStackTrace();
            throw new RuntimeException("Failed to create subgenre");
        }
    }
}
