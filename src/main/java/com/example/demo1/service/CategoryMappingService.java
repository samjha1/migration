package com.example.demo1.service;

import javax.sql.DataSource;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds and caches the UUID (source) -> INTEGER (target) category mapping
 * by querying jippy_fm.categories after categories have been migrated.
 *
 * The category migration stores the original MySQL UUID in the
 * source_category_id column of jippy_fm.categories. This service reads
 * that column so product migration can look up the new integer category_id.
 */
@Component
public class CategoryMappingService {

    private final JdbcTemplate jdbcTemplate;
    private volatile Map<String, Integer> categoryMapping;

    public CategoryMappingService(@Qualifier("fmCloneDataSource") DataSource dataSource) {
        this.jdbcTemplate = new JdbcTemplate(dataSource);
    }

    /**
     * (Re)loads the mapping from PostgreSQL. Call this after the category
     * migration job completes successfully.
     */
    public Map<String, Integer> loadCategoryMapping() {
        List<Map<String, Object>> rows = jdbcTemplate.queryForList(
                "SELECT category_id, source_category_id " +
                "FROM jippy_fm.categories " +
                "WHERE source_category_id IS NOT NULL"
        );

        Map<String, Integer> map = new HashMap<>();
        for (Map<String, Object> row : rows) {
            String uuid = (String) row.get("source_category_id");
            Integer id = ((Number) row.get("category_id")).intValue();
            map.put(uuid, id);
        }

        this.categoryMapping = map;
        return map;
    }

    public Map<String, Integer> getMapping() {
        if (categoryMapping == null || categoryMapping.isEmpty()) {
            return loadCategoryMapping();
        }
        return categoryMapping;
    }
}
