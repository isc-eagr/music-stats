package library.controller;

import library.dto.GenreCardDTO;
import library.entity.Genre;
import library.service.CatalogDetailService;
import library.service.CatalogSliceService;
import library.service.GenreService;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.util.MultiValueMap;
import org.springframework.web.bind.annotation.*;

import java.util.List;
import java.util.Map;

@Controller
@RequestMapping("/genres")
public class GenreController {
    
    private final GenreService genreService;
    private final CatalogSliceService catalogSliceService;
    
    public GenreController(GenreService genreService, CatalogSliceService catalogSliceService) {
        this.genreService = genreService;
        this.catalogSliceService = catalogSliceService;
    }
    
    @GetMapping
    public String listGenres(
            @RequestParam(required = false) String q,
            @RequestParam(defaultValue = "plays") String sortby,
            @RequestParam(defaultValue = "desc") String sortdir,
            @RequestParam(required = false) Integer randomSeed,
            @RequestParam MultiValueMap<String, String> params,
            Model model) {
        
        // Get filtered and sorted genres
        // Other catalogs, gender, release and listen years narrow the list to a slice
        CatalogSliceService.SliceView slice = catalogSliceService.view(CatalogDetailService.Dimension.GENRE, "/genres", params);
        List<GenreCardDTO> genres = genreService.getGenres(q, sortby, sortdir, randomSeed, slice.filters());

        long totalCount = slice.filtered() ? genres.size() : genreService.countGenres(q);
        
        // Add data to model
        model.addAttribute("currentSection", "genres");
        model.addAttribute("genres", genres);
        model.addAttribute("slice", slice);
        model.addAttribute("totalCount", totalCount);
        model.addAttribute("startIndex", totalCount > 0 ? 1 : 0);
        model.addAttribute("endIndex", totalCount);
        
        // Add filter values to maintain state
        model.addAttribute("searchQuery", q);
        model.addAttribute("sortBy", sortby);
        model.addAttribute("sortDir", sortdir);
        
        return "genres/list";
    }

    @GetMapping("/{id}/image")
    @ResponseBody
    public byte[] getGenreImage(@PathVariable Integer id) {
        byte[] image = genreService.getGenreImage(id);
        return image != null ? image : new byte[0];
    }

    /**
     * API endpoint to get all genres for dropdowns.
     */
    @GetMapping("/api/list")
    @ResponseBody
    public java.util.List<java.util.Map<String, Object>> listGenresApi() {
        return genreService.getAllGenresSimple();
    }
    
    @PostMapping("/create")
    @ResponseBody
    public Map<String, Object> createGenre(@RequestBody Map<String, String> payload) {
        try {
            Genre genre = new Genre();
            genre.setName(payload.get("name"));
            Genre created = genreService.createGenre(genre);
            Map<String, Object> response = new java.util.HashMap<>();
            response.put("id", created.getId());
            response.put("name", created.getName());
            return response;
        } catch (Exception e) {
            e.printStackTrace();
            throw new RuntimeException("Failed to create genre");
        }
    }
}
