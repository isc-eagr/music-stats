package library.service;

import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * Keeps expensive overview aggregates warm across visits, filters, sorts and pages. Entries live for hours:
 * any write request clears them (OverviewCacheInvalidationInterceptor) and the Hot 100 import clears its chart,
 * so edits show on the next visit.
 */
@Service
public class OverviewCacheService {

    private static final Duration DEFAULT_TTL = Duration.ofHours(6);

    private final ConcurrentHashMap<String, CacheEntry> entries = new ConcurrentHashMap<>();
    private final long ttlNanos;
    private final LongSupplier nanoTime;

    public OverviewCacheService() {
        this(DEFAULT_TTL, System::nanoTime);
    }

    OverviewCacheService(Duration ttl, LongSupplier nanoTime) {
        this.ttlNanos = ttl.toNanos();
        this.nanoTime = nanoTime;
    }

    @SuppressWarnings("unchecked")
    public <T> List<T> get(String key, Supplier<List<T>> loader) {
        long now = nanoTime.getAsLong();
        CacheEntry entry = entries.get(key);
        if (entry == null || now - entry.createdAtNanos() >= ttlNanos) {
            // Loaded outside the map: album and artist loaders read the cached song rows themselves, and a nested
            // ConcurrentHashMap.compute throws "Recursive update". Two requests racing a cold key both load; the last wins.
            entry = new CacheEntry(now, List.copyOf(loader.get()));
            entries.put(key, entry);
        }
        return new ArrayList<>((List<T>) entry.rows());
    }

    /** Drops every entry whose key starts with the prefix, so the next read reloads it (after a link, merge or import). */
    public void invalidate(String prefix) {
        entries.keySet().removeIf(key -> key.startsWith(prefix));
    }

    private record CacheEntry(long createdAtNanos, List<?> rows) {
    }
}
