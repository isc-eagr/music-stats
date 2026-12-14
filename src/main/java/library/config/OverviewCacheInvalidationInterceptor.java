package library.config;

import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import library.service.OverviewCacheService;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

import java.util.Set;

/**
 * The chart overview cache holds rows for hours, and those rows carry library data (song links, names, gender,
 * covers) that any page can edit. Every write request therefore clears it, so the next overview visit reloads.
 */
@Component
public class OverviewCacheInvalidationInterceptor implements HandlerInterceptor {

    private static final Set<String> READ_METHODS = Set.of("GET", "HEAD", "OPTIONS");

    private final OverviewCacheService cacheService;

    public OverviewCacheInvalidationInterceptor(OverviewCacheService cacheService) {
        this.cacheService = cacheService;
    }

    @Override
    public void afterCompletion(HttpServletRequest request, HttpServletResponse response, Object handler, Exception ex) {
        if (!READ_METHODS.contains(request.getMethod())) {
            cacheService.invalidate("");
        }
    }
}
