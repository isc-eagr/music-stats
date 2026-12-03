package library.repository;

import library.dto.CatalogBreakdownCounts;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.List;

/**
 * Reads the rows of a catalog breakdown query: columns bd_gender, bd_genre, bd_ethnicity, bd_language,
 * bd_country and cnt, one row per combination of those values.
 */
final class BreakdownRows {

    private BreakdownRows() {
    }

    static CatalogBreakdownCounts collect(JdbcTemplate jdbcTemplate, String sql, List<?> params) {
        CatalogBreakdownCounts.Builder counts = new CatalogBreakdownCounts.Builder();
        jdbcTemplate.query(sql, rs -> {
            counts.add(id(rs.getObject("bd_gender")), id(rs.getObject("bd_genre")), id(rs.getObject("bd_ethnicity")),
                id(rs.getObject("bd_language")), rs.getString("bd_country"), rs.getLong("cnt"));
        }, params.toArray());
        return counts.build();
    }

    private static Integer id(Object value) {
        return value instanceof Number number ? number.intValue() : null;
    }
}
