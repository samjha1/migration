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
 *
 * Some source categories share the exact same title. PostgreSQL only keeps one
 * row per category_name, so only one of their UUIDs can be stored in
 * source_category_id. Any remaining UUIDs are resolved by matching the source
 * title against jippy_fm.categories.category_name.
 */
@Component
public class CategoryMappingService {

    private final JdbcTemplate jdbcTemplate;
    private final JdbcTemplate sourceJdbcTemplate;
    private volatile Map<String, Integer> categoryMapping;

    public CategoryMappingService(@Qualifier("fmCloneDataSource") DataSource dataSource,
                                  @Qualifier("sourceDataSource") DataSource sourceDataSource) {
        this.jdbcTemplate = new JdbcTemplate(dataSource);
        this.sourceJdbcTemplate = new JdbcTemplate(sourceDataSource);
    }

    /**
     * (Re)loads the mapping from PostgreSQL. Call this after the category
     * migration job completes successfully.
     */
    public Map<String, Integer> loadCategoryMapping() {
        List<Map<String, Object>> rows = jdbcTemplate.queryForList(
                "SELECT category_id, source_category_id, category_name " +
                "FROM jippy_fm.categories"
        );

        Map<String, Integer> map = new HashMap<>();
        Map<String, Integer> idByCategoryName = new HashMap<>();

        for (Map<String, Object> row : rows) {
            Integer id = ((Number) row.get("category_id")).intValue();
            String uuid = (String) row.get("source_category_id");
            String categoryName = (String) row.get("category_name");

            if (uuid != null) {
                map.put(uuid, id);
            }
            if (categoryName != null) {
                idByCategoryName.put(categoryName, id);
            }
        }

        // Duplicate source titles: resolve every UUID with that title to the
        // single target row that PostgreSQL kept for that category_name.
        List<Map<String, Object>> sourceRows = sourceJdbcTemplate.queryForList(
                "SELECT id, title FROM vendor_categories WHERE id IS NOT NULL"
        );
        for (Map<String, Object> row : sourceRows) {
            String uuid = (String) row.get("id");
            String title = (String) row.get("title");
            if (uuid != null && !map.containsKey(uuid)) {
                Integer id = idByCategoryName.get(title);
                if (id != null) {
                    map.put(uuid, id);
                }
            }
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
