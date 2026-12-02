package library.controller;

import library.service.AppConfigService;
import library.service.ChartService;
import library.service.SongMergeService;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

/** Merge another song (the source) into the song detail page's song (the destination). */
@RestController
@RequestMapping("/songs/{id}/merge")
public class SongMergeController {

    private final SongMergeService songMergeService;
    private final ChartService chartService;
    private final AppConfigService appConfigService;

    public SongMergeController(SongMergeService songMergeService, ChartService chartService, AppConfigService appConfigService) {
        this.songMergeService = songMergeService;
        this.chartService = chartService;
        this.appConfigService = appConfigService;
    }

    @GetMapping("/preview")
    public ResponseEntity<?> preview(@PathVariable Integer id, @RequestParam Integer sourceId) {
        try {
            return ResponseEntity.ok(songMergeService.preview(id, sourceId));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("message", e.getMessage()));
        }
    }

    @PostMapping
    public ResponseEntity<?> merge(@PathVariable Integer id, @RequestBody SongMergeService.MergeRequest request) {
        try {
            SongMergeService.MergeResult result = songMergeService.merge(id, request);
            if (!result.linkChangedSongIds().isEmpty() && appConfigService.isCombineLinkedSongsEnabled()) {
                chartService.regenerateAffectedWeeklySongChartsForSongIds(result.linkChangedSongIds());
            }
            return ResponseEntity.ok(Map.of(
                    "movedPlays", result.movedPlays(),
                    "movedChartRows", result.movedChartRows(),
                    "chartsPendingRegeneration", chartService.getWeeksPendingRegeneration().size(),
                    "periodChartsToReview", chartService.getPeriodChartsNeedingReview().size()
            ));
        } catch (IllegalArgumentException e) {
            return ResponseEntity.badRequest().body(Map.of("message", e.getMessage()));
        }
    }
}
