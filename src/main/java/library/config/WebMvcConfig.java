package library.config;

import library.controller.AutomationBannerInterceptor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
public class WebMvcConfig implements WebMvcConfigurer {

    private final AutomationBannerInterceptor automationBannerInterceptor;
    private final OverviewCacheInvalidationInterceptor overviewCacheInvalidationInterceptor;
    private final WeeklyChartSyncInterceptor weeklyChartSyncInterceptor;

    public WebMvcConfig(AutomationBannerInterceptor automationBannerInterceptor,
                        OverviewCacheInvalidationInterceptor overviewCacheInvalidationInterceptor,
                        WeeklyChartSyncInterceptor weeklyChartSyncInterceptor) {
        this.automationBannerInterceptor = automationBannerInterceptor;
        this.overviewCacheInvalidationInterceptor = overviewCacheInvalidationInterceptor;
        this.weeklyChartSyncInterceptor = weeklyChartSyncInterceptor;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(automationBannerInterceptor);
        registry.addInterceptor(overviewCacheInvalidationInterceptor);
        registry.addInterceptor(weeklyChartSyncInterceptor);
    }
}
