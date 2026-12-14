package library.config;

import library.service.OverviewCacheService;
import org.junit.jupiter.api.Test;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class OverviewCacheInvalidationInterceptorTest {

    @Test
    void writeRequestsClearTheOverviewCacheAndReadsKeepIt() {
        OverviewCacheService cache = new OverviewCacheService();
        OverviewCacheInvalidationInterceptor interceptor = new OverviewCacheInvalidationInterceptor(cache);
        AtomicInteger loads = new AtomicInteger();
        cache.get("billboard:song", () -> List.of(loads.incrementAndGet()));

        // Browsing the overview (or any page) keeps the rows warm for hours
        interceptor.afterCompletion(new MockHttpServletRequest("GET", "/charts/overview/data"), new MockHttpServletResponse(), null, null);
        cache.get("billboard:song", () -> List.of(loads.incrementAndGet()));
        assertThat(loads).hasValue(1);

        // Any save (an artist's gender, a song link, a merge) can change overview rows, so the next visit reloads
        interceptor.afterCompletion(new MockHttpServletRequest("POST", "/artists/1"), new MockHttpServletResponse(), null, null);
        cache.get("billboard:song", () -> List.of(loads.incrementAndGet()));
        assertThat(loads).hasValue(2);
    }
}
