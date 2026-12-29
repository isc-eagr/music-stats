package library.service;

import library.util.BillboardHot100ImportSupport;
import library.util.ChartSongMatcher;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * The Auto-link tool of the Hot 100, TRL and Vato's Cuntdown overviews. The page cannot undo a link (and on TRL and the
 * Cuntdown it renames the chart entry to the library names), so the matches are listed first and only the ones the user
 * keeps are saved.
 */
@Service
public class ChartAutoLinkService {

    /** One proposed link. Appearances = days or weeks on the chart; loose = the names differ enough to deserve a look. */
    public record AutoLink(String key, String artist, String title, int appearances, String matchedArtist, String matchedTitle,
                           boolean loose, String target) {
    }

    private record Unlinked(String key, String artist, String title, int appearances) {
    }

    private record Proposal(Unlinked entry, ChartSongMatcher.Song song, boolean loose) {
        AutoLink toLink(String target) {
            return new AutoLink(entry.key(), entry.artist(), entry.title(), entry.appearances(), song.artist(), song.title(), loose, target);
        }
    }

    private static final String LIBRARY = "Library";
    private static final String TRL_SONGS = "TRL songs";
    private static final Comparator<AutoLink> LOOSE_FIRST = Comparator.comparing(AutoLink::loose).reversed()
            .thenComparing(Comparator.comparingInt(AutoLink::appearances).reversed());

    private final JdbcTemplate jdbcTemplate;
    private final SongLinkService songLinkService;
    private final TrlService trlService;
    private final BillboardHot100Service billboardHot100Service;

    public ChartAutoLinkService(JdbcTemplate jdbcTemplate, SongLinkService songLinkService, TrlService trlService,
                                BillboardHot100Service billboardHot100Service) {
        this.jdbcTemplate = jdbcTemplate;
        this.songLinkService = songLinkService;
        this.trlService = trlService;
        this.billboardHot100Service = billboardHot100Service;
    }

    // ------------------------------------------------------------------ Hot 100

    public List<AutoLink> findHot100Links() {
        return hot100Proposals(entry -> true).stream().map(proposal -> proposal.toLink(LIBRARY)).sorted(LOOSE_FIRST).toList();
    }

    /** Saves the matches with these keys; the chart keeps Billboard's own names. Returns how many songs were linked. */
    public int linkHot100(Collection<String> keys) {
        Set<String> kept = new HashSet<>(keys);
        Map<String, Integer> songIds = new HashMap<>();
        hot100Proposals(entry -> kept.contains(entry.key()))
                .forEach(proposal -> songIds.put(proposal.entry().key(), proposal.song().id()));
        if (songIds.isEmpty()) return 0;
        // One key covers every upper / lower case spelling Billboard used for the song
        List<Object[]> links = new ArrayList<>();
        jdbcTemplate.query("SELECT DISTINCT artist_name, song_title FROM billboard_hot100_entry WHERE song_id IS NULL", rs -> {
            String artist = rs.getString("artist_name");
            String title = rs.getString("song_title");
            Integer songId = songIds.get(BillboardHot100ImportSupport.identityKey(null, artist, title));
            if (songId != null) links.add(new Object[] {songId, artist, title});
        });
        billboardHot100Service.linkSongs(links);
        return songIds.size();
    }

    /** Read from the run table, which already has one row per song. */
    private List<Proposal> hot100Proposals(Predicate<Unlinked> wanted) {
        return propose(unlinked("""
                SELECT identity_key AS entry_key, artist_name, song_title, weeks_on_chart AS appearances
                FROM billboard_hot100_debut
                WHERE song_id IS NULL
                """).stream().filter(wanted).toList(), librarySongs());
    }

    // ------------------------------------------------------------------ Vato's Cuntdown

    public List<AutoLink> findCuntdownLinks() {
        return cuntdownProposals().stream().map(proposal -> proposal.toLink(LIBRARY)).sorted(LOOSE_FIRST).toList();
    }

    /** Saves the matches with these keys. Returns how many songs were linked. */
    @Transactional
    public int linkCuntdown(Collection<String> keys) {
        Set<String> kept = new HashSet<>(keys);
        List<Object[]> updates = cuntdownProposals().stream()
                .filter(proposal -> kept.contains(proposal.entry().key()))
                .map(proposal -> new Object[] {proposal.song().id(), proposal.song().artist(), proposal.song().title(),
                        proposal.entry().artist(), proposal.entry().title()})
                .toList();
        jdbcTemplate.batchUpdate("""
                UPDATE vatos_cuntdown_entry SET song_id = ?, artist_name = ?, song_title = ?
                WHERE song_id IS NULL
                  AND LOWER(TRIM(artist_name)) = LOWER(TRIM(?)) AND LOWER(TRIM(song_title)) = LOWER(TRIM(?))
                """, updates);
        return updates.size();
    }

    private List<Proposal> cuntdownProposals() {
        return propose(unlinked("""
                SELECT LOWER(TRIM(artist_name)) || '||' || LOWER(TRIM(song_title)) AS entry_key,
                       artist_name, song_title, COUNT(DISTINCT chart_date) AS appearances
                FROM vatos_cuntdown_entry
                WHERE song_id IS NULL AND artist_name IS NOT NULL AND song_title IS NOT NULL
                GROUP BY LOWER(TRIM(artist_name)), LOWER(TRIM(song_title))
                """), librarySongs());
    }

    // ------------------------------------------------------------------ TRL

    /** Daily chart entries that belong to a TRL song, and TRL songs that are in the library. */
    public List<AutoLink> findTrlLinks() {
        List<AutoLink> links = new ArrayList<>();
        trlEntryProposals().forEach(proposal -> links.add(proposal.toLink(TRL_SONGS)));
        trlSongProposals().forEach(proposal -> links.add(proposal.toLink(LIBRARY)));
        return links.stream().sorted(LOOSE_FIRST).toList();
    }

    /** Saves the matches with these keys. Returns how many were linked. */
    @Transactional
    public int linkTrl(Collection<String> keys) {
        Set<String> kept = new HashSet<>(keys);
        List<Proposal> entries = trlEntryProposals().stream().filter(proposal -> kept.contains(proposal.entry().key())).toList();
        List<Proposal> songs = trlSongProposals().stream().filter(proposal -> kept.contains(proposal.entry().key())).toList();
        // The entries go first: linking a TRL song to the library also renames the chart entries it has by then
        jdbcTemplate.batchUpdate("""
                UPDATE trl_chart_entry SET debut_id = ?
                WHERE debut_id IS NULL
                  AND LOWER(TRIM(artist_name)) = LOWER(TRIM(?)) AND LOWER(TRIM(song_title)) = LOWER(TRIM(?))
                """, entries.stream().map(proposal -> new Object[] {proposal.song().id(), proposal.entry().artist(),
                proposal.entry().title()}).toList());
        songs.forEach(proposal -> trlService.linkToLibrary(debutId(proposal.entry().key()), proposal.song().id(),
                proposal.song().artist(), proposal.song().title()));
        return entries.size() + songs.size();
    }

    private List<Proposal> trlEntryProposals() {
        List<ChartSongMatcher.Song> trlSongs = jdbcTemplate.query("""
                SELECT id, artist_name, song_title FROM trl_debut WHERE artist_name IS NOT NULL AND song_title IS NOT NULL
                """, (rs, rowNum) -> new ChartSongMatcher.Song(rs.getInt("id"), rs.getString("artist_name"),
                rs.getString("song_title"), List.of()));
        return propose(unlinked("""
                SELECT 'entry:' || LOWER(TRIM(artist_name)) || '||' || LOWER(TRIM(song_title)) AS entry_key,
                       artist_name, song_title, COUNT(DISTINCT chart_date) AS appearances
                FROM trl_chart_entry
                WHERE debut_id IS NULL AND artist_name IS NOT NULL AND song_title IS NOT NULL
                GROUP BY LOWER(TRIM(artist_name)), LOWER(TRIM(song_title))
                """), trlSongs);
    }

    /** A library song stands for one TRL song only, so the ones already taken are left out. */
    private List<Proposal> trlSongProposals() {
        Set<Integer> taken = new HashSet<>(jdbcTemplate.queryForList(
                "SELECT song_id FROM trl_debut WHERE song_id IS NOT NULL", Integer.class));
        return propose(unlinked("""
                SELECT 'song:' || id AS entry_key, artist_name, song_title, days_on_countdown AS appearances
                FROM trl_debut
                WHERE song_id IS NULL AND artist_name IS NOT NULL AND song_title IS NOT NULL
                ORDER BY days_on_countdown DESC, id
                """), librarySongs()).stream().filter(proposal -> taken.add(proposal.song().id())).toList();
    }

    private static int debutId(String key) {
        return Integer.parseInt(key.substring("song:".length()));
    }

    // ------------------------------------------------------------------ matching

    private List<Unlinked> unlinked(String sql) {
        return jdbcTemplate.query(sql, (rs, rowNum) -> new Unlinked(rs.getString("entry_key"),
                rs.getString("artist_name"), rs.getString("song_title"), rs.getInt("appearances")));
    }

    private List<ChartSongMatcher.Song> librarySongs() {
        Map<Integer, List<String>> featured = new HashMap<>();
        jdbcTemplate.query("SELECT f.song_id, a.name FROM SongFeaturedArtist f JOIN Artist a ON a.id = f.artist_id",
                rs -> {
                    featured.computeIfAbsent(rs.getInt("song_id"), ignored -> new ArrayList<>()).add(rs.getString("name"));
                });
        return jdbcTemplate.query("SELECT s.id, a.name AS artist_name, s.name FROM Song s JOIN Artist a ON a.id = s.artist_id",
                (rs, rowNum) -> new ChartSongMatcher.Song(rs.getInt("id"), rs.getString("artist_name"), rs.getString("name"),
                        featured.getOrDefault(rs.getInt("id"), List.of())));
    }

    private List<Proposal> propose(List<Unlinked> entries, List<ChartSongMatcher.Song> songs) {
        if (entries.isEmpty()) return List.of();
        Map<Integer, ChartSongMatcher.Song> songsById = new HashMap<>();
        songs.forEach(song -> songsById.put(song.id(), song));
        ChartSongMatcher matcher = new ChartSongMatcher(songs);
        List<Proposal> proposals = new ArrayList<>();
        for (Unlinked entry : entries) {
            ChartSongMatcher.Match match = matcher.match(entry.artist(), entry.title());
            Integer songId = match == null ? null : singleSong(match.songIds());
            if (songId != null) proposals.add(new Proposal(entry, songsById.get(songId), match.loose()));
        }
        return proposals;
    }

    /** Songs that fit equally well only count as one when they are linked versions; otherwise the user has to pick. */
    private Integer singleSong(List<Integer> songIds) {
        if (songIds.size() == 1) return songIds.getFirst();
        Map<Integer, Integer> groups = songLinkService.getGroupIdsForSongs(songIds);
        boolean sameSong = groups.size() == songIds.size() && new HashSet<>(groups.values()).size() == 1;
        return sameSong ? songLinkService.chooseMainSongId(songIds) : null;
    }
}
