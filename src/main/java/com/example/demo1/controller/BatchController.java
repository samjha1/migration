package com.example.demo1.controller;

import com.example.demo1.service.CategoryImageMigrationService;
import com.example.demo1.service.CategoryMappingService;
import com.example.demo1.service.CategoryMigrationService;
import com.example.demo1.service.ProductMigrationService;

// Moved in Spring Batch 6:
import org.springframework.batch.core.job.Job;
// ✅ New path in Spring Batch 6
import org.springframework.batch.core.job.JobExecution;
import org.springframework.batch.core.job.parameters.JobParameters;
import org.springframework.batch.core.job.parameters.JobParametersBuilder;
import org.springframework.batch.core.launch.JobLauncher;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;
/**
 * REST API to trigger Spring Batch migration jobs.
 *
 * Endpoints:
 *   POST /api/batch/categories   -> batch-wise migration of categories + their images
 *                                   (category_type is always 'ALL')
 *   POST /api/batch/category-images -> separate batch API: upload category images to S3
 *   POST /api/batch/products     -> batch-wise migration of products + their photos
 *   POST /api/batch/migrate-all  -> runs categories, then builds UUID->integer mapping, then products
 *   GET  /api/batch/status/{jobId} -> check status of a specific job execution
 *
 * Run order: categories FIRST (PostgreSQL auto-generates integer category_id),
 * then products (uses the UUID->integer mapping to set the correct category_id).
 */
@RestController
@RequestMapping("/api/batch")
public class BatchController {

    private final JobLauncher jobLauncher;
    private final Job migrateCategoriesJob;
    private final Job migrateProductsJob;
    private final CategoryMappingService categoryMappingService;
    private final CategoryImageMigrationService categoryImageMigrationService;
    private final CategoryMigrationService categoryMigrationService;
    private final ProductMigrationService productMigrationService;

    public BatchController(JobLauncher jobLauncher,
                           @Qualifier("migrateCategoriesJob") Job migrateCategoriesJob,
                           @Qualifier("migrateProductsJob") Job migrateProductsJob,
                           CategoryMappingService categoryMappingService,
                           CategoryImageMigrationService categoryImageMigrationService,
                           CategoryMigrationService categoryMigrationService,
                           ProductMigrationService productMigrationService) {
        this.jobLauncher = jobLauncher;
        this.migrateCategoriesJob = migrateCategoriesJob;
        this.migrateProductsJob = migrateProductsJob;
        this.categoryMappingService = categoryMappingService;
        this.categoryImageMigrationService = categoryImageMigrationService;
        this.categoryMigrationService = categoryMigrationService;
        this.productMigrationService = productMigrationService;
    }

    /**
     * Batch-wise migration of categories AND their images.
     *
     * Each call processes up to batchSize source categories:
     *   - upserts category_name / source_category_id
     *   - forces category_type = 'ALL'
     *   - downloads vendor_categories.photo, uploads it to S3 and updates
     *     jippy_fm.categories.category_image_url
     *
     * Call repeatedly with the returned lastId until hasMore is false.
     * Example: POST /api/batch/categories?lastId=0&batchSize=5
     */
    @PostMapping("/categories")
    public ResponseEntity<Map<String, Object>> migrateCategories(
            @RequestParam(defaultValue = "0") int lastId,
            @RequestParam(defaultValue = "5") int batchSize) {

        Map<String, Object> result = categoryMigrationService.migrateBatch(lastId, batchSize);

        if (Boolean.TRUE.equals(result.get("hasMore"))) {
            result.put("message",
                    "Category + image batch migrated. Call again with lastId=" + result.get("lastId"));
        } else {
            // All categories are migrated; refresh UUID -> integer mapping for products.
            categoryMappingService.loadCategoryMapping();
            result.put("message", "Categories + images migration completed and mapping loaded");
        }

        return ResponseEntity.ok(result);
    }

    /**
     * Batch-wise migration of products AND their photos.
     *
     * Each call processes up to batchSize source products:
     *   - resolves the category UUID to the target integer category_id
     *   - upserts the product with the correct column types
     *     (has_options is an integer in PostgreSQL)
     *   - downloads master_products.photo, uploads it to S3 and updates photo
     *
     * Call repeatedly with the returned lastId until hasMore is false.
     * Example: POST /api/batch/products?lastId=0&batchSize=5
     */
    @PostMapping("/products")
    public ResponseEntity<Map<String, Object>> migrateProducts(
            @RequestParam(defaultValue = "0") long lastId,
            @RequestParam(defaultValue = "5") int batchSize) {

        Map<String, Object> result = productMigrationService.migrateBatch(lastId, batchSize);

        if (Boolean.TRUE.equals(result.get("hasMore"))) {
            result.put("message",
                    "Product batch migrated. Call again with lastId=" + result.get("lastId"));
        } else {
            result.put("message", "Products migration completed");
        }

        return ResponseEntity.ok(result);
    }

    /**
     * Combined endpoint: runs categories, then builds mapping, then products.
     * Convenience for one-click full migration.
     */
    @PostMapping("/migrate-all")
    public ResponseEntity<Map<String, Object>> migrateAll() throws Exception {
        // 1. Categories
        JobParameters catParams = new JobParametersBuilder()
                .addLong("timestamp", System.currentTimeMillis())
                .toJobParameters();
        JobExecution catExec = jobLauncher.run(migrateCategoriesJob, catParams);

        // 2. Load UUID -> integer mapping from PostgreSQL
        categoryMappingService.loadCategoryMapping();

        // 3. Products
        JobParameters prodParams = new JobParametersBuilder()
                .addLong("timestamp", System.currentTimeMillis())
                .toJobParameters();
        JobExecution prodExec = jobLauncher.run(migrateProductsJob, prodParams);

        Map<String, Object> resp = new HashMap<>();
        resp.put("message", "Full migration completed (categories + products)");
        resp.put("categoriesJobId", catExec.getId());
        resp.put("categoriesStatus", catExec.getStatus().toString());
        resp.put("productsJobId", prodExec.getId());
        resp.put("productsStatus", prodExec.getStatus().toString());
        return ResponseEntity.ok(resp);
    }

    /**
     * Optional image-only batch API (useful for retrying images).
     *
     * /api/batch/categories already migrates categories and images together.
     * This endpoint reads the source image URL directly from MySQL
     * vendor_categories.photo (resolved via source_category_id, falling back to
     * category_name), uploads it to S3 and updates
     * jippy_fm.categories.category_image_url.
     *
     * Call repeatedly with the returned lastId until hasMore is false.
     * Example: POST /api/batch/category-images?lastId=0&batchSize=5
     */
    @PostMapping("/category-images")
    public ResponseEntity<Map<String, Object>> migrateCategoryImages(
            @RequestParam(defaultValue = "0") int lastId,
            @RequestParam(defaultValue = "5") int batchSize) {
        return ResponseEntity.ok(categoryImageMigrationService.migrateBatch(lastId, batchSize));
    }

    /**
     * Check the status of a job execution by its job execution ID.
     */
    @GetMapping("/status/{jobId}")
    public ResponseEntity<Map<String, Object>> getStatus(@PathVariable Long jobId) {
        Map<String, Object> resp = new HashMap<>();
        resp.put("jobExecutionId", jobId);
        resp.put("note", "Inject JobExplorer to return full status (STARTED/COMPLETED/FAILED).");
        return ResponseEntity.ok(resp);
    }

    private Map<String, Object> buildResponse(String message, JobExecution execution) {
        Map<String, Object> resp = new HashMap<>();
        resp.put("message", message);
        resp.put("jobId", execution.getId());
        resp.put("jobName", execution.getJobInstance().getJobName());
        resp.put("status", execution.getStatus().toString());
        resp.put("startTime", execution.getStartTime());
        resp.put("createTime", execution.getCreateTime());
        return resp;
    }
}
