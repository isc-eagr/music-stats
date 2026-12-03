package library.repository;

import library.dto.ArtistStatsQuery;
import library.dto.ArtistStatsRow;
import library.dto.CatalogBreakdownCounts;

import java.util.List;

public interface ArtistRepositoryCustom {
    List<ArtistStatsRow> findArtistsWithStats(ArtistStatsQuery query);

    Long countArtistsWithFilters(ArtistStatsQuery query);

    CatalogBreakdownCounts countArtistBreakdownsWithFilters(ArtistStatsQuery query);

    library.dto.ListenedSongs findFirstAndLastListenedSongs(int artistId, boolean includeMain, boolean includeGroups, boolean includeFeatured);
}
