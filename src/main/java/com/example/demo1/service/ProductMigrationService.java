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
 * Batch-wise migration for products and their photos.
 *
 * Each call processes up to batchSize source products (master_products.id > lastId):
 *   1. resolves the source category UUID to the target integer category_id
 *   2. upserts the product into jippy_fm.master_products
 *      (has_options = 0, options = NULL, product_type = 'p')
 *   3. uploads master_products.photo to S3 and stores the S3 URL
 *
 * Keep calling with the returned lastId until hasMore is false.
 */
@Service
public class ProductMigrationService {

    private static final int DEFAULT_BATCH_SIZE = 5;
    private static final int MAX_BATCH_SIZE = 100;

    private final JdbcTemplate sourceJdbcTemplate;
    private final JdbcTemplate targetJdbcTemplate;
    private final CategoryMappingService categoryMappingService;
    private final ImageUploadService imageUploadService;

    public ProductMigrationService(
            @Qualifier("sourceDataSource") DataSource sourceDataSource,
            @Qualifier("fmCloneDataSource") DataSource fmCloneDataSource,
            CategoryMappingService categoryMappingService,
            ImageUploadService imageUploadService) {
        this.sourceJdbcTemplate = new JdbcTemplate(sourceDataSource);
        this.targetJdbcTemplate = new JdbcTemplate(fmCloneDataSource);
        this.categoryMappingService = categoryMappingService;
        this.imageUploadService = imageUploadService;
    }

    /**
     * Migrates the next batch of products and their photos.
     *
     * @param lastId    cursor: only products with id > lastId are considered
     * @param batchSize number of products per call (defaults to 5, capped at 100)
     */
    public Map<String, Object> migrateBatch(long lastId, int batchSize) {
        int size = batchSize <= 0 ? DEFAULT_BATCH_SIZE : Math.min(batchSize, MAX_BATCH_SIZE);

        // Fetch one extra row so we know whether another batch remains.
        List<Map<String, Object>> rows = sourceJdbcTemplate.queryForList("""
                SELECT id,
                       name AS productName,
                       description,
                       photo,
                       categoryID AS sourceCategoryId,
                       categoryTitle AS categoryName,
                       veg,
                       cuisine_type AS cuisineType,
                       created_at AS createdAt,
                       updated_at AS updatedAt
                FROM master_products
                WHERE id > ?
                ORDER BY id
                LIMIT ?
                """, lastId, size + 1);

        boolean hasMore = rows.size() > size;
        if (hasMore) {
            rows = new ArrayList<>(rows.subList(0, size));
        }

        Map<String, Integer> categoryMapping = categoryMappingService.loadCategoryMapping();

        int processed = 0;
        int imagesProcessed = 0;
        int imagesSkipped = 0;
        int imagesFailed = 0;
        int failed = 0;
        long newLastId = lastId;
        List<Map<String, Object>> errors = new ArrayList<>();

        for (Map<String, Object> row : rows) {
            long productId = ((Number) row.get("id")).longValue();
            newLastId = productId;

            String productName = (String) row.get("productName");
            String sourceCategoryId = (String) row.get("sourceCategoryId");
            String categoryName = (String) row.get("categoryName");
            String sourcePhoto = (String) row.get("photo");
            boolean isVeg = toBoolean(row.get("veg"));

            Integer categoryId = categoryMapping.get(sourceCategoryId);
            if (categoryId == null) {
                failed++;
                Map<String, Object> error = new LinkedHashMap<>();
                error.put("productId", productId);
                error.put("productName", productName);
                error.put("sourceCategoryId", sourceCategoryId);
                error.put("error", "No category mapping found. Run /api/batch/categories first.");
                errors.add(error);
                continue;
            }

            try {
                List<Map<String, Object>> upserted = targetJdbcTemplate.queryForList("""
                        INSERT INTO jippy_fm.master_products
                        (master_product_id, master_product_name, description, photo, category_id, category_name,
                         is_veg, cuisine_type, has_options, options, created_at, created_by, updated_at, updated_by,
                         product_type)
                        VALUES (?, ?, ?, '', ?, ?, ?, ?, 0, NULL, ?, 0, ?, 0, 'p')
                        ON CONFLICT (master_product_id) DO UPDATE SET
                            master_product_name = EXCLUDED.master_product_name,
                            description = EXCLUDED.description,
                            category_id = EXCLUDED.category_id,
                            category_name = EXCLUDED.category_name,
                            is_veg = EXCLUDED.is_veg,
                            cuisine_type = EXCLUDED.cuisine_type,
                            has_options = 0,
                            options = NULL,
                            updated_at = EXCLUDED.updated_at,
                            updated_by = EXCLUDED.updated_by,
                            product_type = 'p'
                        RETURNING photo
                        """,
                        productId,
                        productName,
                        row.get("description"),
                        categoryId,
                        categoryName,
                        isVeg,
                        row.get("cuisineType"),
                        row.get("createdAt"),
                        row.get("updatedAt"));

                processed++;

                String currentPhoto = (String) upserted.get(0).get("photo");

                if (sourcePhoto == null || sourcePhoto.isBlank()
                        || imageUploadService.isAlreadyUploaded(currentPhoto)) {
                    imagesSkipped++;
                    continue;
                }

                try {
                    String uploadedUrl = imageUploadService.isAlreadyUploaded(sourcePhoto)
                            ? sourcePhoto
                            : imageUploadService.upload(sourcePhoto, "products/" + productId + "/images");

                    targetJdbcTemplate.update("""
                            UPDATE jippy_fm.master_products
                            SET photo = ?,
                                updated_at = CURRENT_TIMESTAMP
                            WHERE master_product_id = ?
                            """, uploadedUrl, productId);
                    imagesProcessed++;
                } catch (Exception imageEx) {
                    imagesFailed++;
                    failed++;
                    errors.add(buildError(productId, productName, sourcePhoto, imageEx));
                }
            } catch (Exception ex) {
                failed++;
                errors.add(buildError(productId, productName, sourcePhoto, ex));
            }
        }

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

    private boolean toBoolean(Object value) {
        if (value instanceof Boolean b) {
            return b;
        }
        if (value instanceof Number n) {
            return n.intValue() != 0;
        }
        return false;
    }

    private Map<String, Object> buildError(long productId, String productName,
                                           String sourceUrl, Exception ex) {
        Map<String, Object> error = new LinkedHashMap<>();
        error.put("productId", productId);
        error.put("productName", productName);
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
