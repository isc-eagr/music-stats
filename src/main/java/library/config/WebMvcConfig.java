package library.config;

import library.controller.AutomationBannerInterceptor;
import org.springframework.context.annotation.Configuration;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

@Configuration
public class WebMvcConfig implements WebMvcConfigurer {

    private final AutomationBannerInterceptor automationBannerInterceptor;
    private final OverviewCacheInvalidationInterceptor overviewCacheInvalidationInterceptor;

    public WebMvcConfig(AutomationBannerInterceptor automationBannerInterceptor,
                        OverviewCacheInvalidationInterceptor overviewCacheInvalidationInterceptor) {
        this.automationBannerInterceptor = automationBannerInterceptor;
        this.overviewCacheInvalidationInterceptor = overviewCacheInvalidationInterceptor;
    }

    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(automationBannerInterceptor);
        registry.addInterceptor(overviewCacheInvalidationInterceptor);
    }
}
