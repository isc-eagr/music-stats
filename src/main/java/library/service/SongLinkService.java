package library.service;

import jakarta.annotation.PostConstruct;
import library.dto.LinkedSongDTO;
import library.util.SongVersions;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

@Service
public class SongLinkService {
    private static final DateTimeFormatter TIMESTAMP_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final Pattern VARIANT_PATTERN = Pattern.compile(
            "(?i)\\b(remix|demo|alternate|alternative|version|edit|radio edit|single edit|club mix|mix|live|acoustic|remaster(?:ed)?|re-record(?:ed)?|instrumental|karaoke|sped up|slowed|deluxe|bonus|feat\\.?|ft\\.?)\\b");

    private record Version(int id, Integer groupId, String name, String releaseDate, String firstPlay) {
    }

    /**
     * The main version comes first: the cleanest title, then the earliest release, the earliest first play, the name
     * and the id. Lists, pages and charts all pick it here, so they always agree.
     */
    private static final Comparator<Version> MAIN_FIRST = Comparator
            .comparingInt((Version song) -> cleanTitleScore(song.name()))
            .thenComparing(Version::releaseDate, Comparator.nullsLast(Comparator.naturalOrder()))
            .thenComparing(Version::firstPlay, Comparator.nullsLast(Comparator.naturalOrder()))
            .thenComparing(Version::name, Comparator.nullsLast(String.CASE_INSENSITIVE_ORDER))
            .thenComparingInt(Version::id);

    private final JdbcTemplate jdbcTemplate;

    public SongLinkService(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @PostConstruct
    public void initialize() {
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS song_link_group (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                )
                """);
        jdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS song_link_group_member (
                    group_id INTEGER NOT NULL,
                    song_id INTEGER NOT NULL PRIMARY KEY,
                    created_at TEXT NOT NULL
                )
                """);
        jdbcTemplate.execute("CREATE INDEX IF NOT EXISTS idx_song_link_group_member_group ON song_link_group_member(group_id)");
    }

    public List<Integer> getLinkedSongIds(Integer songId) {
        Integer groupId = getGroupId(songId);
        if (groupId == null) {
            return List.of(songId);
        }
        return jdbcTemplate.queryForList(
                "SELECT song_id FROM song_link_group_member WHERE group_id = ? ORDER BY song_id",
                Integer.class,
                groupId
        );
    }

    public Map<Integer, Integer> getGroupIdsForSongs(List<Integer> songIds) {
        if (songIds == null || songIds.isEmpty()) {
            return Map.of();
        }
        Set<Integer> requestedSongIds = new HashSet<>(songIds);
        Map<Integer, Integer> result = new HashMap<>();
        jdbcTemplate.query("SELECT song_id, group_id FROM song_link_group_member", rs -> {
            if (requestedSongIds.contains(rs.getInt("song_id"))) {
                result.put(rs.getInt("song_id"), rs.getInt("group_id"));
            }
        });
        return result;
    }

    public List<LinkedSongDTO> getLinkedSongs(Integer songId) {
        List<Integer> ids = getLinkedSongIds(songId);
        if (ids.isEmpty()) {
            return List.of();
        }
        String placeholders = String.join(",", ids.stream().map(id -> "?").toList());
        List<LinkedSongDTO> songs = jdbcTemplate.query("""
                SELECT s.id, s.name, s.artist_id, ar.name as artist_name, s.album_id, al.name as album_name,
                       s.length_seconds, COUNT(p.id) as play_count
                FROM Song s
                INNER JOIN Artist ar ON s.artist_id = ar.id
                LEFT JOIN Album al ON s.album_id = al.id
                LEFT JOIN Play p ON p.song_id = s.id
                WHERE s.id IN (%s)
                GROUP BY s.id, s.name, s.artist_id, ar.name, s.album_id, al.name, s.length_seconds
                """.formatted(placeholders), (rs, rowNum) -> {
            LinkedSongDTO dto = new LinkedSongDTO();
            dto.setId(rs.getInt("id"));
            dto.setName(rs.getString("name"));
            dto.setArtistId(rs.getInt("artist_id"));
            dto.setArtistName(rs.getString("artist_name"));
            int albumId = rs.getInt("album_id");
            dto.setAlbumId(rs.wasNull() ? null : albumId);
            dto.setAlbumName(rs.getString("album_name"));
            int lengthSeconds = rs.getInt("length_seconds");
            dto.setLengthSeconds(rs.wasNull() ? null : lengthSeconds);
            dto.setLengthFormatted(formatLength(dto.getLengthSeconds()));
            dto.setPlayCount(rs.getInt("play_count"));
            return dto;
        }, ids.toArray());

        Integer mainId = chooseMainSongId(ids);
        songs.forEach(song -> song.setCleanest(song.getId().equals(mainId)));
        songs.sort(Comparator.comparing((LinkedSongDTO song) -> !Boolean.TRUE.equals(song.getCleanest()))
                .thenComparing(LinkedSongDTO::getName, String.CASE_INSENSITIVE_ORDER));
        return songs;
    }

    /** The main version among these songs (some or all versions of one song), or null when there are none. */
    public Integer chooseMainSongId(Collection<Integer> songIds) {
        if (songIds == null || songIds.isEmpty()) {
            return null;
        }
        return loadVersions("s.id IN (SELECT value FROM json_each(?))", songIds.toString()).stream()
                .min(MAIN_FIRST).map(Version::id).orElse(null);
    }

    /** The row of the main version among these rows of one song. */
    public <T> T chooseRepresentativeSong(List<T> songs, Function<T, Integer> idExtractor) {
        Integer mainId = chooseMainSongId(songs.stream().map(idExtractor).filter(Objects::nonNull).toList());
        return songs.stream().filter(song -> Objects.equals(idExtractor.apply(song), mainId))
                .findFirst().orElse(songs.getFirst());
    }

    /** Every linked song counting under the main version of its group. */
    public SongVersions mainVersions() {
        Map<Integer, List<Version>> groups = loadVersions("m.group_id IS NOT NULL").stream()
                .collect(Collectors.groupingBy(Version::groupId));
        Map<Integer, Integer> entries = new HashMap<>();
        for (List<Version> versions : groups.values()) {
            int mainId = versions.stream().min(MAIN_FIRST).orElseThrow().id();
            versions.forEach(version -> entries.put(version.id(), mainId));
        }
        return new SongVersions(entries);
    }

    /** The versions among these songs a list leaves out because the main one among them stands for the song. */
    public Set<Integer> hiddenVersions(Collection<Integer> songIds) {
        Set<Integer> hidden = new LinkedHashSet<>();
        if (songIds.isEmpty()) {
            return hidden;
        }
        Set<Integer> shownGroups = new HashSet<>();
        loadVersions("m.group_id IS NOT NULL AND s.id IN (SELECT value FROM json_each(?))", songIds.toString()).stream()
                .sorted(MAIN_FIRST)
                .filter(version -> !shownGroups.add(version.groupId()))
                .forEach(version -> hidden.add(version.id()));
        return hidden;
    }

    static int cleanTitleScore(String name) {
        if (name == null) {
            return 1000;
        }
        int score = name.length();
        Matcher matcher = VARIANT_PATTERN.matcher(name);
        while (matcher.find()) {
            score += 200;
        }
        score += count(name, '(') * 20;
        score += count(name, '[') * 20;
        score += count(name, '-') * 5;
        return score;
    }

    /**
     * Saves the versions listed on a song's page. A newly added song brings the versions it already has, so no link is
     * lost. A version taken off the list stops being linked; taking all of them off only takes this song out, and the
     * others stay linked together. Returns every song whose group may have changed.
     */
    @Transactional
    public Set<Integer> saveLinkedSongs(Integer songId, List<Integer> requestedSongIds) {
        Set<Integer> requested = new LinkedHashSet<>();
        if (requestedSongIds != null) {
            requestedSongIds.stream().filter(id -> id != null && !id.equals(songId)).forEach(requested::add);
        }
        Set<Integer> current = new LinkedHashSet<>(getLinkedSongIds(songId));
        Set<Integer> impacted = new LinkedHashSet<>(current);
        current.remove(songId);

        if (requested.stream().noneMatch(current::contains)) {
            removeSong(songId);
        } else {
            current.stream().filter(id -> !requested.contains(id)).forEach(this::removeSong);
        }

        Set<Integer> members = new LinkedHashSet<>();
        members.add(songId);
        for (Integer id : requested) {
            members.add(id);
            members.addAll(getLinkedSongIds(id));
        }
        impacted.addAll(members);
        if (members.size() > 1) {
            linkTogether(members);
        }
        return impacted;
    }

    /** Puts these songs in one group, reusing a group one of them is already in. */
    private void linkTogether(Set<Integer> songIds) {
        Integer groupId = songIds.stream().map(this::getGroupId).filter(Objects::nonNull).findFirst()
                .orElseGet(this::createGroup);
        String now = now();
        for (Integer songId : songIds) {
            jdbcTemplate.update("""
                    INSERT INTO song_link_group_member (group_id, song_id, created_at) VALUES (?, ?, ?)
                    ON CONFLICT(song_id) DO UPDATE SET group_id = excluded.group_id
                    """, groupId, songId, now);
        }
        jdbcTemplate.update("UPDATE song_link_group SET updated_at = ? WHERE id = ?", now, groupId);
        jdbcTemplate.update("DELETE FROM song_link_group WHERE id NOT IN (SELECT group_id FROM song_link_group_member)");
    }

    /** Takes a song out of its link group; a group left with a single song is dissolved. */
    @Transactional
    public void removeSong(Integer songId) {
        Integer groupId = getGroupId(songId);
        if (groupId == null) {
            return;
        }
        jdbcTemplate.update("DELETE FROM song_link_group_member WHERE song_id = ?", songId);
        Integer remaining = jdbcTemplate.queryForObject(
                "SELECT COUNT(*) FROM song_link_group_member WHERE group_id = ?", Integer.class, groupId);
        if (remaining != null && remaining < 2) {
            jdbcTemplate.update("DELETE FROM song_link_group_member WHERE group_id = ?", groupId);
            jdbcTemplate.update("DELETE FROM song_link_group WHERE id = ?", groupId);
        }
    }

    /** Drops the links of songs that no longer exist. Returns the versions they were linked to. */
    @Transactional
    public Set<Integer> removeDeletedSongs() {
        List<Integer> deleted = jdbcTemplate.queryForList(
                "SELECT song_id FROM song_link_group_member WHERE song_id NOT IN (SELECT id FROM Song)", Integer.class);
        Set<Integer> versions = new LinkedHashSet<>();
        deleted.forEach(id -> versions.addAll(getLinkedSongIds(id)));
        deleted.forEach(this::removeSong);
        deleted.forEach(versions::remove);
        return versions;
    }

    public List<String> getAffectedWeeklyPeriodKeysForLinkedSongs() {
        return jdbcTemplate.queryForList("""
                SELECT DISTINCT %s as period_key
                FROM Play p
                INNER JOIN song_link_group_member slgm ON slgm.song_id = p.song_id
                WHERE p.play_date IS NOT NULL
                  AND p.song_id IS NOT NULL
                  AND slgm.group_id IN (
                      SELECT group_id
                      FROM song_link_group_member
                      GROUP BY group_id
                      HAVING COUNT(*) > 1
                  )
                ORDER BY period_key
                """.formatted(ChartService.weekKeySql("p.play_date")), String.class);
    }

    public List<String> getAffectedWeeklyPeriodKeysForSongIds(Set<Integer> songIds) {
        if (songIds == null || songIds.isEmpty()) {
            return List.of();
        }
        String placeholders = String.join(",", songIds.stream().map(id -> "?").toList());
        return jdbcTemplate.queryForList("""
                SELECT DISTINCT %s as period_key
                FROM Play
                WHERE song_id IN (%s)
                  AND play_date IS NOT NULL
                ORDER BY period_key
                """.formatted(ChartService.weekKeySql("play_date"), placeholders), String.class, songIds.toArray());
    }

    private Integer getGroupId(Integer songId) {
        List<Integer> groupIds = jdbcTemplate.queryForList(
                "SELECT group_id FROM song_link_group_member WHERE song_id = ?", Integer.class, songId);
        return groupIds.isEmpty() ? null : groupIds.getFirst();
    }

    private Integer createGroup() {
        String now = now();
        jdbcTemplate.update("INSERT INTO song_link_group (created_at, updated_at) VALUES (?, ?)", now, now);
        return jdbcTemplate.queryForObject("SELECT last_insert_rowid()", Integer.class);
    }

    private static int count(String value, char character) {
        return (int) value.chars().filter(c -> c == character).count();
    }

    private String formatLength(Integer lengthSeconds) {
        if (lengthSeconds == null || lengthSeconds <= 0) {
            return null;
        }
        return String.format("%d:%02d", lengthSeconds / 60, lengthSeconds % 60);
    }

    private String now() {
        return LocalDateTime.now().format(TIMESTAMP_FORMAT);
    }

    private List<Version> loadVersions(String condition, Object... params) {
        return jdbcTemplate.query("""
                SELECT s.id, m.group_id, s.name, DATE(COALESCE(s.release_date, al.release_date)) AS release_date,
                       (SELECT MIN(DATE(p.play_date)) FROM Play p WHERE p.song_id = s.id) AS first_play
                FROM Song s
                LEFT JOIN song_link_group_member m ON m.song_id = s.id
                LEFT JOIN Album al ON al.id = s.album_id
                WHERE %s
                """.formatted(condition), (rs, i) -> new Version(rs.getInt("id"), (Integer) rs.getObject("group_id"),
                rs.getString("name"), rs.getString("release_date"), rs.getString("first_play")), params);
    }
}
