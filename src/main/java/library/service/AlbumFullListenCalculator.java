package library.service;

import library.dto.AlbumFullListenStats;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.RequestContextHolder;

import java.time.LocalDate;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Counts full album listens. Each listen is judged against the tracklist the album had that day: a song
 * joins on its "added to album" date, or on its own release date when that is later than the album's, and
 * never later than its first play. Songs without such a date were there from day one.
 */
@Service
public class AlbumFullListenCalculator {

    private static final int MIN_ALBUM_TRACKS_FOR_FULL_LISTENS = 5;
    private static final String REQUEST_MEMO_ATTRIBUTE = AlbumFullListenCalculator.class.getName() + ".allJson:";

    private final JdbcTemplate jdbcTemplate;
    private final AppConfigService appConfigService;

    public AlbumFullListenCalculator(JdbcTemplate jdbcTemplate, AppConfigService appConfigService) {
        this.jdbcTemplate = jdbcTemplate;
        this.appConfigService = appConfigService;
    }

    /**
     * All-album stats as JSON for the list queries. A catalog request can run the list, count
     * and gender-count queries with the same full-listen filters, so the result is shared for
     * the rest of the current HTTP request (never across requests).
     */
    public String calculateAllAsJson() {
        AppConfigService.AlbumFullListenConfig config = appConfigService.getAlbumFullListenConfig();
        RequestAttributes request = RequestContextHolder.getRequestAttributes();
        String memoKey = REQUEST_MEMO_ATTRIBUTE + config;
        if (request != null && request.getAttribute(memoKey, RequestAttributes.SCOPE_REQUEST) instanceof String json) {
            return json;
        }
        String json = toJson(calculate(null, config));
        if (request != null) {
            request.setAttribute(memoKey, json, RequestAttributes.SCOPE_REQUEST);
        }
        return json;
    }

    private static String toJson(Map<Integer, AlbumFullListenStats> statsByAlbum) {
        StringBuilder json = new StringBuilder("[");
        boolean first = true;
        for (Map.Entry<Integer, AlbumFullListenStats> entry : statsByAlbum.entrySet()) {
            if (!first) {
                json.append(',');
            }
            first = false;
            AlbumFullListenStats stats = entry.getValue();
            json.append("{\"albumId\":").append(entry.getKey())
                    .append(",\"firstFullListenDate\":");
            if (stats.firstFullListenDate() == null) {
                json.append("null");
            } else {
                json.append('\"').append(stats.firstFullListenDate()).append('\"');
            }
            json.append(",\"lastFullListenDate\":");
            if (stats.lastFullListenDate() == null) {
                json.append("null");
            } else {
                json.append('\"').append(stats.lastFullListenDate()).append('\"');
            }
            json.append(",\"fullAlbumPlays\":").append(stats.fullAlbumPlays()).append('}');
        }
        return json.append(']').toString();
    }

    public AlbumFullListenStats calculateForAlbum(int albumId) {
        return calculate(Set.of(albumId)).getOrDefault(albumId, new AlbumFullListenStats(null, null, 0));
    }

    public Map<Integer, AlbumFullListenStats> calculateForAlbums(Collection<Integer> albumIds) {
        if (albumIds == null || albumIds.isEmpty()) return Collections.emptyMap();
        return calculate(new HashSet<>(albumIds));
    }

    /** One play of a period; {@code album} is null without one, remixes never count. */
    public record PeriodPlay(int song, Integer album, boolean remix) {
    }

    /**
     * When each full listen up to {@code to} ended (its last play's date and time), oldest first, for the albums that can
     * have one in the period at least {@code years} after their last one before it. Going through every play takes too long for a page, so
     * the period's own plays (in order) rule out almost every album first, and only the others get their history read.
     */
    public Map<Integer, List<String>> comebackListenTimes(List<PeriodPlay> plays, LocalDate from, LocalDate to, int years) {
        Set<Integer> albumIds = plays.stream().map(PeriodPlay::album).filter(Objects::nonNull).collect(Collectors.toSet());
        if (albumIds.isEmpty()) return Collections.emptyMap();
        AppConfigService.AlbumFullListenConfig config = appConfigService.getAlbumFullListenConfig();
        Map<Integer, Tracklist> tracklists = loadTracklists(config, albumIds);
        tracklists.keySet().retainAll(possiblyHeardInFull(plays, tracklists, config, from));
        // One day more than the years: 29/02 plus some years is 28/02
        LocalDate longAgo = to.minusYears(years).plusDays(2);
        keepPlayedLongAgo(tracklists, longAgo.isBefore(from) ? longAgo : from);
        return tracklists.isEmpty() ? Collections.emptyMap() : listenTimesOf(tracklists, config, to);
    }

    /** Albums that may have ended a full listen in the period: asks for the fewest songs any tracklist size needs. */
    private Set<Integer> possiblyHeardInFull(List<PeriodPlay> plays, Map<Integer, Tracklist> tracklists,
                                             AppConfigService.AlbumFullListenConfig config, LocalDate from) {
        // A listen that began before the period has its last play from before among these, or too many songs came between
        Set<Integer> possible = new HashSet<>(jdbcTemplate.queryForList("SELECT s.album_id FROM Play p LEFT JOIN Song s ON s.id = p.song_id"
                + " WHERE p.play_date < ? AND (p.song_id IS NULL OR LOWER(s.name) NOT LIKE '%remix%')"
                + " ORDER BY p.play_date DESC, p.id DESC LIMIT ?", Integer.class, from.toString(), config.allowedInterruptingSongs() + 1));
        Map<Integer, RunState> states = new HashMap<>();
        long position = 0;
        for (PeriodPlay play : plays) {
            if (play.remix()) continue;
            position++;
            Tracklist tracklist = tracklists.get(play.album());
            if (tracklist == null || possible.contains(play.album())) continue;
            RunState state = states.computeIfAbsent(play.album(), ignored -> new RunState());
            state.accept(position, play.song(), null, tracklist.fewestRequiredSongs(), config.allowedInterruptingSongs());
            if (!state.fullListenTimes.isEmpty()) possible.add(play.album());
        }
        return possible;
    }

    /** Drops the albums without enough different songs played before that day for a full listen. */
    private void keepPlayedLongAgo(Map<Integer, Tracklist> tracklists, LocalDate before) {
        if (tracklists.isEmpty()) return;
        List<Object> params = new ArrayList<>(tracklists.keySet());
        params.add(before.toString());
        Map<Integer, Integer> songs = new HashMap<>();
        jdbcTemplate.query("SELECT s.album_id, COUNT(*) AS songs FROM Song s WHERE s.album_id IN (" + placeholders(tracklists.size())
                + ") AND EXISTS (SELECT 1 FROM Play p WHERE p.song_id = s.id AND p.play_date < ?) GROUP BY s.album_id",
                (org.springframework.jdbc.core.RowCallbackHandler) rs -> songs.put(rs.getInt("album_id"), rs.getInt("songs")),
                params.toArray());
        tracklists.entrySet().removeIf(e -> songs.getOrDefault(e.getKey(), 0) < e.getValue().fewestRequiredSongs());
    }

    /**
     * The end of every full listen of these albums, from their own plays only: the plays between two of them are counted
     * just far enough to know whether they break the run.
     */
    private Map<Integer, List<String>> listenTimesOf(Map<Integer, Tracklist> tracklists, AppConfigService.AlbumFullListenConfig config,
                                                     LocalDate to) {
        List<Object> params = new ArrayList<>(tracklists.keySet());
        params.add(to.plusDays(1).toString());
        params.add(config.allowedInterruptingSongs() + 1);
        Map<Integer, RunState> states = new HashMap<>();
        Map<Integer, Long> positions = new HashMap<>();
        jdbcTemplate.query("WITH own AS (SELECT s.album_id, p.song_id, p.play_date, p.id,"
                + " LAG(p.play_date) OVER album AS prev_date, LAG(p.id) OVER album AS prev_id"
                + " FROM Song s CROSS JOIN Play p ON p.song_id = s.id"
                + " WHERE s.album_id IN (" + placeholders(tracklists.size()) + ") AND LOWER(s.name) NOT LIKE '%remix%' AND p.play_date < ?"
                + " WINDOW album AS (PARTITION BY s.album_id ORDER BY p.play_date, p.id))"
                + " SELECT album_id, song_id, play_date, (SELECT COUNT(*) FROM (SELECT 1 FROM Play i"
                + " WHERE i.play_date >= own.prev_date AND i.play_date <= own.play_date"
                + " AND (i.play_date > own.prev_date OR i.id > own.prev_id) AND (i.play_date < own.play_date OR i.id < own.id)"
                + " AND (i.song_id IS NULL OR i.song_id NOT IN (SELECT id FROM Song WHERE name IS NULL OR LOWER(name) LIKE '%remix%'))"
                + " LIMIT ?)) AS between_plays FROM own ORDER BY album_id, play_date, id",
                (org.springframework.jdbc.core.RowCallbackHandler) rs -> {
            int albumId = rs.getInt("album_id"), songId = rs.getInt("song_id");
            String playDate = rs.getString("play_date");
            states.computeIfAbsent(albumId, ignored -> new RunState())
                    .accept(positions.merge(albumId, rs.getInt("between_plays") + 1L, Long::sum), songId, playDate,
                            tracklists.get(albumId).requiredSongsOn(datePart(playDate), songId), config.allowedInterruptingSongs());
        }, params.toArray());
        return listenTimes(states);
    }

    private static Map<Integer, List<String>> listenTimes(Map<Integer, RunState> states) {
        Map<Integer, List<String>> result = new HashMap<>();
        states.forEach((albumId, state) -> {
            if (!state.fullListenTimes.isEmpty()) result.put(albumId, state.fullListenTimes);
        });
        return result;
    }

    private static String placeholders(int count) {
        return String.join(",", Collections.nCopies(count, "?"));
    }

    private Map<Integer, AlbumFullListenStats> calculate(Set<Integer> targetAlbumIds) {
        return calculate(targetAlbumIds, appConfigService.getAlbumFullListenConfig());
    }

    private Map<Integer, AlbumFullListenStats> calculate(Set<Integer> targetAlbumIds,
                                                         AppConfigService.AlbumFullListenConfig config) {
        Map<Integer, AlbumFullListenStats> result = new HashMap<>();
        listenTimes(targetAlbumIds, config).forEach((albumId, times) -> result.put(albumId, new AlbumFullListenStats(
                times.stream().map(AlbumFullListenCalculator::datePart).filter(Objects::nonNull).findFirst().orElse(null),
                datePart(times.getLast()), times.size())));
        return Collections.unmodifiableMap(result);
    }

    /** The end of every full listen per album, oldest first. */
    private Map<Integer, List<String>> listenTimes(Set<Integer> targetAlbumIds, AppConfigService.AlbumFullListenConfig config) {
        Map<Integer, Tracklist> tracklists = loadTracklists(config, targetAlbumIds);
        if (tracklists.isEmpty()) {
            return Collections.emptyMap();
        }

        // One chronological pass keeps this O(number of plays). Each album state
        // retains only its current candidate window and slides past excess interruptions.
        Map<Integer, RunState> states = new HashMap<>();
        Map<Integer, Integer> albumBySong = new HashMap<>();
        if (targetAlbumIds == null) {
            jdbcTemplate.query("SELECT id, album_id FROM Song WHERE album_id IS NOT NULL",
                    (org.springframework.jdbc.core.RowCallbackHandler) rs -> albumBySong.put(rs.getInt("id"), rs.getInt("album_id")));
        } else {
            jdbcTemplate.query("SELECT id, album_id FROM Song WHERE album_id IN (" + placeholders(targetAlbumIds.size()) + ")",
                    (org.springframework.jdbc.core.RowCallbackHandler) rs -> albumBySong.put(rs.getInt("id"), rs.getInt("album_id")),
                    targetAlbumIds.toArray());
        }
        // NULL names, like remixes, are excluded by the original SQL predicate.
        Set<Integer> excludedSongs = new HashSet<>(jdbcTemplate.queryForList(
                "SELECT id FROM Song WHERE name IS NULL OR LOWER(name) LIKE '%remix%'", Integer.class));
        long[] globalPosition = {0L};
        // Stream the Play index once instead of joining Song for every play. Plays of excluded
        // songs are skipped without taking a position; every other play (including unmatched
        // ones) counts as an interruption for the albums it does not belong to.
        jdbcTemplate.query("SELECT play_date, song_id FROM Play ORDER BY play_date, id",
                (org.springframework.jdbc.core.RowCallbackHandler) rs -> {
            int songId = rs.getInt("song_id");
            boolean songWasNull = rs.wasNull();
            if (!songWasNull && excludedSongs.contains(songId)) return;
            long position = ++globalPosition[0];
            Integer albumId = songWasNull ? null : albumBySong.get(songId);
            Tracklist tracklist = albumId != null ? tracklists.get(albumId) : null;
            if (tracklist != null) {
                String playDate = rs.getString("play_date");
                states.computeIfAbsent(albumId, ignored -> new RunState())
                        .accept(position, songId, playDate,
                                tracklist.requiredSongsOn(datePart(playDate), songId), config.allowedInterruptingSongs());
            }
        });
        return listenTimes(states);
    }

    private Map<Integer, Tracklist> loadTracklists(AppConfigService.AlbumFullListenConfig config,
                                                   Set<Integer> targetAlbumIds) {
        StringBuilder sql = new StringBuilder("""
                SELECT s.id, s.album_id, a.release_date AS album_date,
                       COALESCE(s.album_added_date, s.release_date) AS added_date
                FROM Song s
                LEFT JOIN Album a ON a.id = s.album_id
                WHERE s.album_id IS NOT NULL
                  AND LOWER(s.name) NOT LIKE '%remix%'
                """);
        Object[] params = new Object[0];
        if (targetAlbumIds != null) {
            sql.append(" AND s.album_id IN (")
                    .append(placeholders(targetAlbumIds.size()))
                    .append(")");
            params = targetAlbumIds.toArray();
        }

        Map<Integer, Tracklist> result = new HashMap<>();
        jdbcTemplate.query(sql.toString(), (org.springframework.jdbc.core.RowCallbackHandler) rs ->
                result.computeIfAbsent(rs.getInt("album_id"), ignored -> new Tracklist(config))
                        .add(rs.getInt("id"), datePart(rs.getString("added_date")), datePart(rs.getString("album_date"))),
                params);
        result.values().removeIf(tracklist -> tracklist.songCount < MIN_ALBUM_TRACKS_FOR_FULL_LISTENS);
        return result;
    }

    private static String datePart(String playDate) {
        if (playDate == null || playDate.isBlank()) {
            return null;
        }
        String trimmed = playDate.trim();
        return trimmed.length() >= 10 ? trimmed.substring(0, 10) : trimmed;
    }

    /** An album's songs, with the ones that had not joined it yet as the plays go by in date order. */
    private static final class Tracklist {
        private final AppConfigService.AlbumFullListenConfig config;
        private final Map<Integer, String> laterSongs = new HashMap<>();
        private int songCount;

        private Tracklist(AppConfigService.AlbumFullListenConfig config) {
            this.config = config;
        }

        private void add(int songId, String addedDate, String albumDate) {
            songCount++;
            if (addedDate != null && albumDate != null && addedDate.compareTo(albumDate) > 0) {
                laterSongs.put(songId, addedDate);
            }
        }

        /** The fewest songs a full listen needed at any size the tracklist may have had. */
        private int fewestRequiredSongs() {
            return IntStream.rangeClosed(MIN_ALBUM_TRACKS_FOR_FULL_LISTENS, songCount).map(config::requiredSongsFor).min().orElseThrow();
        }

        /** Songs a full listen needed on that day; a bigger tracklist can need fewer, so never more than today. */
        private int requiredSongsOn(String date, int playedSongId) {
            int requiredToday = config.requiredSongsFor(songCount);
            if (laterSongs.isEmpty() || date == null) {
                return requiredToday;
            }
            laterSongs.remove(playedSongId);
            laterSongs.values().removeIf(addedDate -> addedDate.compareTo(date) <= 0);
            int songsThen = songCount - laterSongs.size();
            return songsThen >= MIN_ALBUM_TRACKS_FOR_FULL_LISTENS
                    ? Math.min(requiredToday, config.requiredSongsFor(songsThen))
                    : requiredToday;
        }
    }

    private static final class RunState {
        private final ArrayDeque<InterruptionGroup> interruptionGroups = new ArrayDeque<>();
        private final Map<Integer, Long> latestOccurrenceBySong = new HashMap<>();
        private final TreeMap<Long, Integer> songsByLatestOccurrence = new TreeMap<>();
        private long albumOccurrence;
        private final List<String> fullListenTimes = new ArrayList<>();

        private void accept(long globalPosition, int songId, String playDate,
                            int requiredSongs, int allowedInterruptingSongs) {
            long currentAlbumOccurrence = ++albumOccurrence;
            long interruptionPrefix = globalPosition - currentAlbumOccurrence;
            if (interruptionGroups.isEmpty()
                    || interruptionGroups.getLast().interruptionPrefix() != interruptionPrefix) {
                interruptionGroups.addLast(new InterruptionGroup(interruptionPrefix, currentAlbumOccurrence));
            }

            long earliestAllowedPrefix = interruptionPrefix - allowedInterruptingSongs;
            while (interruptionGroups.getFirst().interruptionPrefix() < earliestAllowedPrefix) {
                interruptionGroups.removeFirst();
            }

            Long previousOccurrence = latestOccurrenceBySong.put(songId, currentAlbumOccurrence);
            if (previousOccurrence != null) {
                songsByLatestOccurrence.remove(previousOccurrence);
            }
            songsByLatestOccurrence.put(currentAlbumOccurrence, songId);

            long earliestAlbumOccurrence = interruptionGroups.getFirst().firstAlbumOccurrence();
            while (!songsByLatestOccurrence.isEmpty()
                    && songsByLatestOccurrence.firstKey() < earliestAlbumOccurrence) {
                Map.Entry<Long, Integer> expired = songsByLatestOccurrence.pollFirstEntry();
                latestOccurrenceBySong.remove(expired.getValue(), expired.getKey());
            }

            if (latestOccurrenceBySong.size() >= requiredSongs) {
                fullListenTimes.add(playDate);
                interruptionGroups.clear();
                latestOccurrenceBySong.clear();
                songsByLatestOccurrence.clear();
            }
        }
    }

    private record InterruptionGroup(long interruptionPrefix, long firstAlbumOccurrence) {
    }
}
