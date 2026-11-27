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
 * Combined, batch-wise migration for categories and their images.
 *
 * Every call processes up to batchSize source categories:
 *   1. upserts the category into jippy_fm.categories with category_type = 'ALL'
 *   2. uploads the source photo (vendor_categories.photo) to S3
 *   3. updates jippy_fm.categories.category_image_url with the S3 URL
 *
 * lastId is the offset returned by the previous call (0 for the first call).
 * Keep calling until hasMore is false.
 */
@Service
public class CategoryMigrationService {

    private static final int DEFAULT_BATCH_SIZE = 5;
    private static final int MAX_BATCH_SIZE = 100;

    private final JdbcTemplate sourceJdbcTemplate;
    private final JdbcTemplate targetJdbcTemplate;
    private final CategoryImageMigrationService imageMigrationService;

    public CategoryMigrationService(
            @Qualifier("sourceDataSource") DataSource sourceDataSource,
            @Qualifier("fmCloneDataSource") DataSource fmCloneDataSource,
            CategoryImageMigrationService imageMigrationService) {
        this.sourceJdbcTemplate = new JdbcTemplate(sourceDataSource);
        this.targetJdbcTemplate = new JdbcTemplate(fmCloneDataSource);
        this.imageMigrationService = imageMigrationService;
    }

    /**
     * Migrates the next batch of categories and their images.
     *
     * @param lastId    offset returned by the previous call (0 for the first call)
     * @param batchSize number of categories per call (defaults to 5, capped at 100)
     */
    public Map<String, Object> migrateBatch(int lastId, int batchSize) {
        int offset = Math.max(lastId, 0);
        int size = batchSize <= 0 ? DEFAULT_BATCH_SIZE : Math.min(batchSize, MAX_BATCH_SIZE);

        // Fetch one extra row so we know whether another batch remains.
        List<Map<String, Object>> rows = sourceJdbcTemplate.queryForList("""
                SELECT t.id, t.title, t.photo
                FROM (
                    SELECT id, title, photo,
                           ROW_NUMBER() OVER (PARTITION BY BINARY title ORDER BY id) AS rn
                    FROM vendor_categories
                    WHERE title IS NOT NULL AND TRIM(title) <> ''
                ) t
                WHERE t.rn = 1
                ORDER BY t.id
                LIMIT ? OFFSET ?
                """, size + 1, offset);

        boolean hasMore = rows.size() > size;
        if (hasMore) {
            rows = new ArrayList<>(rows.subList(0, size));
        }

        int processed = 0;
        int imagesProcessed = 0;
        int imagesSkipped = 0;
        int imagesFailed = 0;
        int failed = 0;
        List<Map<String, Object>> errors = new ArrayList<>();

        for (Map<String, Object> row : rows) {
            String sourceCategoryId = (String) row.get("id");
            String categoryName = (String) row.get("title");
            String sourcePhoto = (String) row.get("photo");

            try {
                // category_type is always 'ALL', regardless of the source vType.
                List<Map<String, Object>> upserted = targetJdbcTemplate.queryForList("""
                        INSERT INTO jippy_fm.categories
                        (category_name, category_type, category_image_url, source_category_id,
                         created_at, created_by, updated_at, updated_by)
                        VALUES (?, 'ALL', '', ?, CURRENT_TIMESTAMP, 0, CURRENT_TIMESTAMP, 0)
                        ON CONFLICT (category_name) DO UPDATE SET
                            category_type = 'ALL',
                            source_category_id = COALESCE(jippy_fm.categories.source_category_id,
                                                          EXCLUDED.source_category_id),
                            updated_at = CURRENT_TIMESTAMP,
                            updated_by = EXCLUDED.updated_by
                        RETURNING category_id, category_image_url
                        """, categoryName, sourceCategoryId);

                processed++;

                Map<String, Object> target = upserted.get(0);
                int categoryId = ((Number) target.get("category_id")).intValue();
                String currentImageUrl = (String) target.get("category_image_url");

                if (sourcePhoto == null || sourcePhoto.isBlank()
                        || imageMigrationService.isAlreadyUploaded(currentImageUrl)) {
                    imagesSkipped++;
                    continue;
                }

                try {
                    String uploadedUrl = imageMigrationService.isAlreadyUploaded(sourcePhoto)
                            ? sourcePhoto
                            : imageMigrationService.uploadImage(sourcePhoto, categoryId);

                    targetJdbcTemplate.update("""
                            UPDATE jippy_fm.categories
                            SET category_image_url = ?,
                                updated_at = CURRENT_TIMESTAMP
                            WHERE category_id = ?
                            """, uploadedUrl, categoryId);
                    imagesProcessed++;
                } catch (Exception imageEx) {
                    imagesFailed++;
                    failed++;
                    errors.add(buildError(sourceCategoryId, categoryName, sourcePhoto, imageEx));
                }
            } catch (Exception ex) {
                failed++;
                errors.add(buildError(sourceCategoryId, categoryName, sourcePhoto, ex));
            }
        }

        int newLastId = offset + rows.size();

        // category_type must always be 'ALL'. This also normalizes rows that were
        // migrated earlier (or exist only in the target) so the rule holds even if
        // the caller stops before the last batch.
        targetJdbcTemplate.update("""
                UPDATE jippy_fm.categories
                SET category_type = 'ALL',
                    updated_at = CURRENT_TIMESTAMP
                WHERE category_type IS DISTINCT FROM 'ALL'
                """);

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("lastId", newLastId);
        result.put("processed", processed);
        result.put("imagesProcessed", imagesProcessed);
        result.put("imagesSkipped", imagesSkipped);
        result.put("imagesFailed", imagesFailed);
        result.put("failed", failed);
        result.put("hasMore", hasMore);
        result.put("batchSize", size);
        result.put("errors", errors);
        return result;
    }

    private Map<String, Object> buildError(String sourceCategoryId, String categoryName,
                                           String sourceUrl, Exception ex) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("sourceCategoryId", sourceCategoryId);
        error.put("categoryName", categoryName);
        error.put("sourceUrl", sourceUrl);
        error.put("error", rootMessage(ex));
        return error;
    }

    private String rootMessage(Throwable ex) {
        Throwable cause = ex;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause.getMessage() != null ? cause.getMessage() : cause.getClass().getSimpleName();
    }
}
