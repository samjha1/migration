package com.example.demo1.service;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import javax.sql.DataSource;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

/**
 * Migrates category images to S3 in cursor-based batches.
 *
 * This is completely independent from the category migration API:
 *   1. reads the source image URL (vendor_categories.photo) from MySQL
 *   2. uploads it to S3 under categories/{categoryId}/images/{uuid}.{ext}
 *   3. updates jippy_fm.categories.category_image_url with the public S3 URL
 *
 * Rows are selected from jippy_fm.categories by category_id > lastId. The
 * source photo is resolved through source_category_id (falling back to the
 * category name for duplicate source titles).
 *
 * The returned lastId is the highest category_id inspected in this batch and
 * should be passed to the next call until hasMore is false.
 */
@Service
public class CategoryImageMigrationService {

    private static final int DEFAULT_BATCH_SIZE = 5;
    private static final int MAX_BATCH_SIZE = 100;

    private final JdbcTemplate jdbcTemplate;
    private final JdbcTemplate sourceJdbcTemplate;
    private final ImageUploadService imageUploadService;

    public CategoryImageMigrationService(
            @Qualifier("fmCloneDataSource") DataSource dataSource,
            @Qualifier("sourceDataSource") DataSource sourceDataSource,
            ImageUploadService imageUploadService) {
        this.jdbcTemplate = new JdbcTemplate(dataSource);
        this.sourceJdbcTemplate = new JdbcTemplate(sourceDataSource);
        this.imageUploadService = imageUploadService;
    }

    /**
     * Uploads the next batch of category images.
     *
     * @param lastId    cursor: only rows with category_id > lastId are considered
     * @param batchSize number of rows to process (defaults to 5, capped at 100)
     */
    public Map<String, Object> migrateBatch(int lastId, int batchSize) {
        int size = batchSize <= 0 ? DEFAULT_BATCH_SIZE : Math.min(batchSize, MAX_BATCH_SIZE);
        String s3UrlPattern = imageUploadService.s3BaseUrl() + "%";

        List<Map<String, Object>> rows = jdbcTemplate.queryForList("""
                SELECT category_id, source_category_id, category_name, category_image_url
                FROM jippy_fm.categories
                WHERE category_id > ?
                  AND (category_image_url IS NULL
                       OR btrim(category_image_url) = ''
                       OR category_image_url NOT LIKE ?)
                ORDER BY category_id
                LIMIT ?
                """, lastId, s3UrlPattern, size);

        int processed = 0;
        int skipped = 0;
        int failed = 0;
        int newLastId = lastId;
        List<Map<String, Object>> errors = new ArrayList<>();

        for (Map<String, Object> row : rows) {
            int categoryId = ((Number) row.get("category_id")).intValue();
            newLastId = categoryId;

            String sourceCategoryId = (String) row.get("source_category_id");
            String categoryName = (String) row.get("category_name");
            String sourceUrl = findSourceImageUrl(sourceCategoryId, categoryName);

            if (sourceUrl == null || sourceUrl.isBlank()) {
                skipped++;
                continue;
            }

            try {
                String uploadedUrl = imageUploadService.isAlreadyUploaded(sourceUrl)
                        ? sourceUrl
                        : imageUploadService.upload(sourceUrl, "categories/" + categoryId + "/images");

                jdbcTemplate.update("""
                        UPDATE jippy_fm.categories
                        SET category_image_url = ?,
                            updated_at = CURRENT_TIMESTAMP
                        WHERE category_id = ?
                        """, uploadedUrl, categoryId);
                processed++;
            } catch (Exception ex) {
                failed++;
                Map<String, Object> error = new LinkedHashMap<>();
                error.put("categoryId", categoryId);
                error.put("sourceUrl", sourceUrl);
                error.put("error", ex.getCause() != null ? ex.getCause().getMessage() : ex.getMessage());
                errors.add(error);
            }
        }

        boolean hasMore = Boolean.TRUE.equals(jdbcTemplate.queryForObject("""
                SELECT EXISTS (
                    SELECT 1
                    FROM jippy_fm.categories
                    WHERE category_id > ?
                      AND (category_image_url IS NULL
                           OR btrim(category_image_url) = ''
                           OR category_image_url NOT LIKE ?)
                )
                """, Boolean.class, newLastId, s3UrlPattern));

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("lastId", newLastId);
        result.put("processed", processed);
        result.put("skipped", skipped);
        result.put("failed", failed);
        result.put("hasMore", hasMore);
        result.put("batchSize", size);
        result.put("errors", errors);
        return result;
    }

    /**
     * Resolves the source image URL from MySQL vendor_categories.
     * Prefers the UUID stored in source_category_id; duplicate titles that were
     * collapsed into one target category fall back to the category name.
     */
    private String findSourceImageUrl(String sourceCategoryId, String categoryName) {
        if (sourceCategoryId != null && !sourceCategoryId.isBlank()) {
            List<String> photos = sourceJdbcTemplate.queryForList("""
                    SELECT photo
                    FROM vendor_categories
                    WHERE id = ?
                      AND photo IS NOT NULL
                      AND TRIM(photo) <> ''
                    """, String.class, sourceCategoryId);
            if (!photos.isEmpty()) {
                return photos.get(0);
            }
        }

        if (categoryName != null && !categoryName.isBlank()) {
            List<String> photos = sourceJdbcTemplate.queryForList("""
                    SELECT photo
                    FROM vendor_categories
                    WHERE title = ?
                      AND photo IS NOT NULL
                      AND TRIM(photo) <> ''
                    ORDER BY id
                    LIMIT 1
                    """, String.class, categoryName);
            if (!photos.isEmpty()) {
                return photos.get(0);
            }
        }

        return null;
    }
}
