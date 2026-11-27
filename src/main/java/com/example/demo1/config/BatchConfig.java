package com.example.demo1.config;

import com.example.demo1.model.Category;
import com.example.demo1.model.Product;
import com.example.demo1.processor.ProductCategoryProcessor;

import javax.sql.DataSource;

// Core classes (moved in Batch 6)
import org.springframework.batch.core.job.Job;
import org.springframework.batch.core.step.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;

// Reader / Writer (moved to infrastructure package in Batch 6)
import org.springframework.batch.infrastructure.item.database.JdbcBatchItemWriter;
import org.springframework.batch.infrastructure.item.database.JdbcCursorItemReader;
import org.springframework.batch.infrastructure.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.infrastructure.item.database.builder.JdbcCursorItemReaderBuilder;
import org.springframework.batch.infrastructure.item.database.BeanPropertyItemSqlParameterSourceProvider;

// RowMapper is core Spring JDBC, NOT Batch
import org.springframework.jdbc.core.BeanPropertyRowMapper;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Spring Batch configuration for migrating data from MySQL (XAMPP) to PostgreSQL schema jippy_fm.
 *
 * Run order:
 *   1. migrateCategoriesJob   -> vendor_categories (MySQL) to jippy_fm.categories (PostgreSQL)
 *   2. migrateProductsJob     -> master_products (MySQL) to jippy_fm.master_products (PostgreSQL)
 *
 * Before products run, the category UUID->integer mapping is loaded from
 * jippy_fm.categories.source_category_id by CategoryMappingService and applied
 * by ProductCategoryProcessor.
 *
 * JobRepository and PlatformTransactionManager are supplied by Spring Boot's Batch
 * auto-configuration (they bind to the @Primary fmCloneDataSource = PostgreSQL).
 */
@Configuration
public class BatchConfig {

    /* ========================================================================
       PRODUCT MIGRATION (run AFTER categories)
       ======================================================================== */

    @Bean
    public JdbcCursorItemReader<Product> productReader(
            @Qualifier("sourceDataSource") DataSource sourceDataSource) {

        return new JdbcCursorItemReaderBuilder<Product>()
                .name("productReader")
                .dataSource(sourceDataSource)
                .fetchSize(100)
                .sql("""
                        SELECT id AS masterProductId,
                               name AS masterProductName,
                               description,
                               photo,
                               categoryID AS sourceCategoryId,
                               categoryTitle AS categoryName,
                               veg AS isVeg,
                               cuisine_type AS cuisineType,
                               created_at AS createdAt,
                               updated_at AS updatedAt
                        FROM master_products
                        """)
                .rowMapper(new BeanPropertyRowMapper<>(Product.class))
                .build();
    }

    @Bean
    public JdbcBatchItemWriter<Product> productWriter(
            @Qualifier("fmCloneDataSource") DataSource fmCloneDataSource) {

        return new JdbcBatchItemWriterBuilder<Product>()
                .dataSource(fmCloneDataSource)
                .sql("""
                        INSERT INTO jippy_fm.master_products
                        (master_product_id, master_product_name, description, photo, category_id, category_name,
                         is_veg, cuisine_type, has_options, options, created_at, created_by, updated_at, updated_by,
                         product_type)
                        VALUES (:masterProductId, :masterProductName, :description, :photo, :categoryId, :categoryName,
                                :isVeg, :cuisineType, 0, NULL,
                                :createdAt, 0, :updatedAt, 0,
                                'p')
                        ON CONFLICT (master_product_id) DO UPDATE SET
                            master_product_name = EXCLUDED.master_product_name,
                            description = EXCLUDED.description,
                            photo = COALESCE(NULLIF(jippy_fm.master_products.photo, ''), EXCLUDED.photo),
                            category_id = EXCLUDED.category_id,
                            category_name = EXCLUDED.category_name,
                            is_veg = EXCLUDED.is_veg,
                            cuisine_type = EXCLUDED.cuisine_type,
                            has_options = 0,
                            options = NULL,
                            updated_at = EXCLUDED.updated_at,
                            updated_by = EXCLUDED.updated_by,
                            product_type = 'p'
                        """)
                .itemSqlParameterSourceProvider(new BeanPropertyItemSqlParameterSourceProvider())
                .build();
    }

    @Bean
    public Step productStep(JobRepository jobRepository,
                            PlatformTransactionManager transactionManager,
                            JdbcCursorItemReader<Product> productReader,
                            JdbcBatchItemWriter<Product> productWriter,
                            ProductCategoryProcessor productCategoryProcessor) {

        return new StepBuilder("productStep", jobRepository)
                .<Product, Product>chunk(100)
                .transactionManager(transactionManager)
                .reader(productReader)
                .processor(productCategoryProcessor)
                .writer(productWriter)
                .build();
    }

    @Bean
    public Job migrateProductsJob(JobRepository jobRepository,
                                  Step productStep) {

        return new JobBuilder("migrateProductsJob", jobRepository)
                .start(productStep)
                .build();
    }

    /* ========================================================================
       CATEGORY MIGRATION (run FIRST - categories must exist before products)

       Category data only (name, source UUID, category_type = 'ALL'). This job
       backs /api/batch/migrate-all. The main /api/batch/categories endpoint
       migrates categories AND images in batches.
       ======================================================================== */

    @Bean
    public JdbcCursorItemReader<Category> categoryReader(
            @Qualifier("sourceDataSource") DataSource sourceDataSource) {

        return new JdbcCursorItemReaderBuilder<Category>()
                .name("categoryReader")
                .dataSource(sourceDataSource)
                .fetchSize(100)
                .sql("""
                        SELECT t.id AS sourceCategoryId,
                               t.title AS categoryName
                        FROM (
                            SELECT id, title,
                                   ROW_NUMBER() OVER (PARTITION BY BINARY title ORDER BY id) AS rn
                            FROM vendor_categories
                            WHERE title IS NOT NULL AND TRIM(title) <> ''
                        ) t
                        WHERE t.rn = 1
                        """)
                .rowMapper(new BeanPropertyRowMapper<>(Category.class))
                .build();
    }

    @Bean
    public JdbcBatchItemWriter<Category> categoryWriter(
            @Qualifier("fmCloneDataSource") DataSource fmCloneDataSource) {

        return new JdbcBatchItemWriterBuilder<Category>()
                .dataSource(fmCloneDataSource)
                .sql("""
                        INSERT INTO jippy_fm.categories
                        (category_name, category_type, category_image_url, source_category_id,
                         created_at, created_by, updated_at, updated_by)
                        VALUES (:categoryName, 'ALL', '', :sourceCategoryId,
                                CURRENT_TIMESTAMP, :createdBy, CURRENT_TIMESTAMP, :updatedBy)
                        ON CONFLICT (category_name) DO UPDATE SET
                            category_type = 'ALL',
                            source_category_id = COALESCE(jippy_fm.categories.source_category_id,
                                                          EXCLUDED.source_category_id),
                            updated_at = CURRENT_TIMESTAMP,
                            updated_by = EXCLUDED.updated_by
                        """)
                .itemSqlParameterSourceProvider(new BeanPropertyItemSqlParameterSourceProvider())
                .build();
    }

    @Bean
    public Step categoryStep(JobRepository jobRepository,
                             PlatformTransactionManager transactionManager,
                             JdbcCursorItemReader<Category> categoryReader,
                             JdbcBatchItemWriter<Category> categoryWriter) {

        return new StepBuilder("categoryStep", jobRepository)
                .<Category, Category>chunk(100)
                .transactionManager(transactionManager)
                .reader(categoryReader)
                .writer(categoryWriter)
                .build();
    }

    @Bean
    public Job migrateCategoriesJob(JobRepository jobRepository,
                                    Step categoryStep) {

        return new JobBuilder("migrateCategoriesJob", jobRepository)
                .start(categoryStep)
                .build();
    }
}
