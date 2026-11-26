package com.example.demo1.controller;

import com.example.demo1.service.CategoryMappingService;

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
 *   POST /api/batch/categories   -> migrate vendor_categories (MySQL) to jippy_fm.categories (PostgreSQL)
 *   POST /api/batch/products     -> migrate master_products (MySQL) to jippy_fm.master_products (PostgreSQL)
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

    public BatchController(JobLauncher jobLauncher,
                           @Qualifier("migrateCategoriesJob") Job migrateCategoriesJob,
                           @Qualifier("migrateProductsJob") Job migrateProductsJob,
                           CategoryMappingService categoryMappingService) {
        this.jobLauncher = jobLauncher;
        this.migrateCategoriesJob = migrateCategoriesJob;
        this.migrateProductsJob = migrateProductsJob;
        this.categoryMappingService = categoryMappingService;
    }

    /**
     * Step 1: Migrate categories from MySQL vendor_categories to PostgreSQL jippy_fm.categories.
     * PostgreSQL auto-generates the new integer category_id for each row and stores
     * the original source UUID in source_category_id for later mapping.
     */
    @PostMapping("/categories")
    public ResponseEntity<Map<String, Object>> migrateCategories() throws Exception {
        JobParameters params = new JobParametersBuilder()
                .addLong("timestamp", System.currentTimeMillis())
                .toJobParameters();
        JobExecution execution = jobLauncher.run(migrateCategoriesJob, params);

        // After categories complete, load the UUID -> integer mapping so products can use it.
        categoryMappingService.loadCategoryMapping();

        return ResponseEntity.ok(buildResponse("Categories migration completed and mapping loaded", execution));
    }

    /**
     * Step 2: Migrate products from MySQL master_products to PostgreSQL jippy_fm.master_products.
     * Each product's source category UUID is replaced with the new integer category_id
     * via ProductCategoryProcessor before writing.
     *
     * Run this ONLY after categories migration completes.
     */
    @PostMapping("/products")
    public ResponseEntity<Map<String, Object>> migrateProducts() throws Exception {
        // Ensure mapping is loaded before processing products
        categoryMappingService.loadCategoryMapping();

        JobParameters params = new JobParametersBuilder()
                .addLong("timestamp", System.currentTimeMillis())
                .toJobParameters();
        JobExecution execution = jobLauncher.run(migrateProductsJob, params);
        return ResponseEntity.ok(buildResponse("Products migration started", execution));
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
