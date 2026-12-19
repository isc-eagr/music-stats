package library.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class SongRepositoryImpl {

	private JdbcTemplate template;

	public SongRepositoryImpl(JdbcTemplate template) {
		this.template = template;
	}

	// Get total number of unique artists
	public long getTotalArtistsCount() {
		String sql = "SELECT COUNT(DISTINCT id) FROM Artist";
		Long count = template.queryForObject(sql, Long.class);
		return count != null ? count : 0;
	}
	
	// Get total number of unique albums
	public long getTotalAlbumsCount() {
		String sql = "SELECT COUNT(DISTINCT id) FROM Album";
		Long count = template.queryForObject(sql, Long.class);
		return count != null ? count : 0;
	}

	// Get total number of songs (a linked group counts once with "Combine linked songs" on, as on the Songs list)
	public long getTotalSongsCount(boolean combineLinkedSongs) {
		String sql = library.util.LinkedSongSql.apply("SELECT COUNT(DISTINCT {SONG_KEY}) FROM Song s {SONG_LINK_JOIN}", combineLinkedSongs);
		Long count = template.queryForObject(sql, Long.class);
		return count != null ? count : 0;
	}

	// Get play counts by account (vatito = primary, robertlover = legacy)
	public java.util.Map<String, Long> getPlayCountsByAccount() {
		String sql = "SELECT COALESCE(account, '') as account, COUNT(*) as cnt FROM Play GROUP BY account";
		java.util.Map<String, Long> result = new java.util.HashMap<>();
		result.put("primary", 0L);   // vatito
		result.put("legacy", 0L);    // robertlover
		result.put("total", 0L);
		
		template.query(sql, rs -> {
			String account = rs.getString("account");
			long count = rs.getLong("cnt");
			if ("vatito".equalsIgnoreCase(account)) {
				result.put("primary", count);
			} else if ("robertlover".equalsIgnoreCase(account)) {
				result.put("legacy", count);
			}
			result.put("total", result.get("total") + count);
		});
		
		return result;
	}
	
	// Get total listening time across all plays
	public String getTotalListeningTime() {
		String sql = """
			SELECT SUM(s.length_seconds) as total_seconds
			FROM Play p
			INNER JOIN Song s ON p.song_id = s.id
			WHERE s.length_seconds IS NOT NULL
			""";
		
		try {
			Integer totalSeconds = template.queryForObject(sql, Integer.class);
			if (totalSeconds == null || totalSeconds == 0) {
				return "0:00";
			}
			return formatDuration(totalSeconds);
		} catch (Exception e) {
			return "0:00";
		}
	}
	
	// Helper method to format duration from seconds
	private String formatDuration(int totalSeconds) {
		if (totalSeconds <= 0) return "0:00";
		
		long days = totalSeconds / 86400;
		long hours = (totalSeconds % 86400) / 3600;
		long minutes = (totalSeconds % 3600) / 60;
		
		if (days > 0) {
			return String.format("%dd %dh %dm", days, hours, minutes);
		} else if (hours > 0) {
			return String.format("%dh %dm", hours, minutes);
		} else {
			return String.format("%dm", minutes);
		}
	}

	// Get play counts by gender (returns map with male, female counts)
	public java.util.Map<String, Long> getPlayCountsByGender() {
		String sql = """
			SELECT 
				CASE 
					WHEN g.name LIKE '%Female%' THEN 'female'
					WHEN g.name LIKE '%Male%' THEN 'male'
					ELSE 'other'
				END as gender,
				COUNT(*) as play_count
			FROM Play p
			INNER JOIN Song s ON p.song_id = s.id
			INNER JOIN Artist a ON s.artist_id = a.id
			LEFT JOIN Gender g ON COALESCE(s.override_gender_id, a.gender_id) = g.id
			GROUP BY 
				CASE 
					WHEN g.name LIKE '%Female%' THEN 'female'
					WHEN g.name LIKE '%Male%' THEN 'male'
					ELSE 'other'
				END
			""";
		
		java.util.Map<String, Long> result = new java.util.HashMap<>();
		result.put("male", 0L);
		result.put("female", 0L);
		result.put("other", 0L);

		template.query(sql, rs -> {
			String gender = rs.getString("gender");
			long count = rs.getLong("play_count");
			result.put(gender, count);
		});
		
		return result;
	}

	// Get listening time by gender (returns map with male, female, other times in seconds)
	public java.util.Map<String, Long> getListeningTimeByGender() {
		String sql = """
			SELECT 
				CASE 
					WHEN g.name LIKE '%Female%' THEN 'female'
					WHEN g.name LIKE '%Male%' THEN 'male'
					ELSE 'other'
				END as gender,
				SUM(COALESCE(s.length_seconds, 0)) as total_seconds
			FROM Play p
			INNER JOIN Song s ON p.song_id = s.id
			INNER JOIN Artist a ON s.artist_id = a.id
			LEFT JOIN Gender g ON COALESCE(s.override_gender_id, a.gender_id) = g.id
			GROUP BY 
				CASE 
					WHEN g.name LIKE '%Female%' THEN 'female'
					WHEN g.name LIKE '%Male%' THEN 'male'
					ELSE 'other'
				END
			""";
		
		java.util.Map<String, Long> result = new java.util.HashMap<>();
		result.put("male", 0L);
		result.put("female", 0L);
		result.put("other", 0L);

		template.query(sql, rs -> {
			String gender = rs.getString("gender");
			long seconds = rs.getLong("total_seconds");
			result.put(gender, seconds);
		});
		
		return result;
	}

	// Get artist counts by gender
	public java.util.Map<String, Long> getArtistCountsByGender() {
		String sql = """
			SELECT 
				CASE 
					WHEN g.name LIKE '%Female%' THEN 'female'
					WHEN g.name LIKE '%Male%' THEN 'male'
					ELSE 'other'
				END as gender,
				COUNT(DISTINCT a.id) as artist_count
			FROM Artist a
			LEFT JOIN Gender g ON a.gender_id = g.id
			GROUP BY 
				CASE 
					WHEN g.name LIKE '%Female%' THEN 'female'
					WHEN g.name LIKE '%Male%' THEN 'male'
					ELSE 'other'
				END
			""";
		
		java.util.Map<String, Long> result = new java.util.HashMap<>();
		result.put("male", 0L);
		result.put("female", 0L);
		result.put("other", 0L);

		template.query(sql, rs -> {
			String gender = rs.getString("gender");
			long count = rs.getLong("artist_count");
			result.put(gender, count);
		});
		
		return result;
	}

	// Get song counts by gender (the song's gender, override first)
	public java.util.Map<String, Long> getSongCountsByGender(boolean combineLinkedSongs) {
		String sql = """
			SELECT 
				CASE 
					WHEN g.name LIKE '%Female%' THEN 'female'
					WHEN g.name LIKE '%Male%' THEN 'male'
					ELSE 'other'
				END as gender,
				COUNT(DISTINCT {SONG_KEY}) as song_count
			FROM Song s
			INNER JOIN Artist a ON s.artist_id = a.id
			{SONG_LINK_JOIN}
			LEFT JOIN Gender g ON COALESCE(s.override_gender_id, a.gender_id) = g.id
			GROUP BY 
				CASE 
					WHEN g.name LIKE '%Female%' THEN 'female'
					WHEN g.name LIKE '%Male%' THEN 'male'
					ELSE 'other'
				END
			""";
		
		java.util.Map<String, Long> result = new java.util.HashMap<>();
		result.put("male", 0L);
		result.put("female", 0L);
		result.put("other", 0L);

		template.query(library.util.LinkedSongSql.apply(sql, combineLinkedSongs), rs -> {
			String gender = rs.getString("gender");
			long count = rs.getLong("song_count");
			result.put(gender, count);
		});
		
		return result;
	}

	// Get album counts by gender
	public java.util.Map<String, Long> getAlbumCountsByGender() {
		String sql = """
			SELECT 
				CASE 
					WHEN g.name LIKE '%Female%' THEN 'female'
					WHEN g.name LIKE '%Male%' THEN 'male'
					ELSE 'other'
				END as gender,
				COUNT(DISTINCT al.id) as album_count
			FROM Album al
			INNER JOIN Artist a ON al.artist_id = a.id
			LEFT JOIN Gender g ON a.gender_id = g.id
			GROUP BY 
				CASE 
					WHEN g.name LIKE '%Female%' THEN 'female'
					WHEN g.name LIKE '%Male%' THEN 'male'
					ELSE 'other'
				END
			""";
		
		java.util.Map<String, Long> result = new java.util.HashMap<>();
		result.put("male", 0L);
		result.put("female", 0L);
		result.put("other", 0L);

		template.query(sql, rs -> {
			String gender = rs.getString("gender");
			long count = rs.getLong("album_count");
			result.put(gender, count);
		});
		
		return result;
	}
}
