package library.config;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import library.service.WeeklyChartSyncService;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import java.util.Set;

/** Brings the weekly charts up to date right after a request that writes (import, match, merge, edit). */
@Component
public class WeeklyChartSyncInterceptor implements HandlerInterceptor {

    private static final Set<String> READ_METHODS = Set.of("GET", "HEAD", "OPTIONS");

    private final WeeklyChartSyncService weeklyChartSyncService;

    public WeeklyChartSyncInterceptor(WeeklyChartSyncService weeklyChartSyncService) {
        this.weeklyChartSyncService = weeklyChartSyncService;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) {
        if (!READ_METHODS.contains(request.getMethod())) {
            weeklyChartSyncService.syncQueuedCharts();
        }
    }
}
