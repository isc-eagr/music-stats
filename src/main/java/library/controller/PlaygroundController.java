package library.controller;

import library.dto.ReignPageDTO;
import library.service.ReignPageBuilder;
import library.service.TopPlayedTimelineService;
import library.service.MaleFunFactsService;
import library.service.PlaygroundService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.server.ResponseStatusException;

import java.util.ArrayList;
import java.util.Comparator;
import java.time.LocalDate;
import java.util.List;
import java.util.Map;

@Controller
public class PlaygroundController {
    private final PlaygroundService playgroundService;
    private final MaleFunFactsService maleFunFactsService;
    private final TopPlayedTimelineService reignService;

    @Autowired
    public PlaygroundController(PlaygroundService playgroundService, MaleFunFactsService maleFunFactsService,
                                TopPlayedTimelineService reignService) {
        this.playgroundService = playgroundService;
        this.maleFunFactsService = maleFunFactsService;
        this.reignService = reignService;
    }

    public PlaygroundController(PlaygroundService playgroundService, MaleFunFactsService maleFunFactsService) {
        this(playgroundService, maleFunFactsService, null);
    }

    public PlaygroundController(PlaygroundService playgroundService, TopPlayedTimelineService reignService) {
        this(playgroundService, null, reignService);
    }

    public PlaygroundController(PlaygroundService playgroundService) {
        this(playgroundService, null, null);
    }

    @GetMapping("/playground")
    public String playground(@RequestParam(name = "year", required = false) Integer year,
                             @RequestParam(name = "view", defaultValue = "activity") String view,
                             @RequestParam(name = "reign", defaultValue = "artists") String reign,
                             Model model) {
        if (year != null && (year < 1 || year > 9998)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Year must be between 1 and 9998");
        }
        if (!List.of("activity", "male", "reigns").contains(view)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown Playground tab");
        }
        model.addAttribute("view", view);
        model.addAttribute("currentSection", "playground");
        if (view.equals("reigns")) {
            model.addAttribute("r", buildReigns(reign));
            return "playground";
        }
        var years = new ArrayList<>(playgroundService.getYears());
        if (view.equals("male")) {
            // No year means all time for this tab.
            model.addAttribute("years", years);
            model.addAttribute("selectedYear", year);
            model.addAttribute("maleFacts", maleFunFactsService.getFacts(year));
            return "playground";
        }
        int selectedYear = year == null ? years.getFirst() : year;
        if (!years.contains(selectedYear)) {
            years.add(selectedYear);
            years.sort(Comparator.reverseOrder());
        }
        model.addAttribute("years", years);
        model.addAttribute("selectedYear", selectedYear);
        model.addAttribute("heatmap", playgroundService.getHeatmap(selectedYear));
        return "playground";
    }

    /** Reigns used to live at /reign/artists, /reign/songs and /reign/genres; old links land on the Playground tab. */
    @GetMapping("/reign/{type}")
    public String oldReignPage(@PathVariable String type) {
        if (!List.of("artists", "songs", "genres").contains(type)) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Unknown reign type");
        }
        return "redirect:/playground?view=reigns&reign=" + type;
    }

    private ReignPageDTO buildReigns(String reign) {
        LocalDate today = LocalDate.now();
        return switch (reign) {
            case "artists" -> ReignPageBuilder.build("artist", "Artist", reignService.getArtistTimeline(), Map.of(), today);
            case "songs" -> ReignPageBuilder.build("song", "Song", reignService.getSongTimeline(), Map.of(), today);
            case "genres" -> ReignPageBuilder.build("genre", "Genre", reignService.getGenreTimeline(),
                    reignService.getGenreGenderShares(), today);
            default -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Unknown reign type");
        };
    }

    public String playground(Integer year, String view, Model model) {
        return playground(year, view, "artists", model);
    }

    public String reigns(String reign, Model model) {
        return playground(null, "reigns", reign, model);
    }

    public String playground(Integer year, Model model) {
        return playground(year, "activity", model);
    }
}
