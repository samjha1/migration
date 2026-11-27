package com.example.demo1.service;

import java.io.InputStream;
import java.net.URI;
import java.net.URLConnection;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import javax.sql.DataSource;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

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
    private final S3Client s3Client;
    private final String s3Bucket;
    private final String s3Region;

    public CategoryImageMigrationService(
            @Qualifier("fmCloneDataSource") DataSource dataSource,
            @Qualifier("sourceDataSource") DataSource sourceDataSource,
            S3Client s3Client,
            @Value("${aws.s3.bucket-name}") String s3Bucket,
            @Value("${aws.s3.region}") String s3Region) {
        this.jdbcTemplate = new JdbcTemplate(dataSource);
        this.sourceJdbcTemplate = new JdbcTemplate(sourceDataSource);
        this.s3Client = s3Client;
        this.s3Bucket = s3Bucket;
        this.s3Region = s3Region;
    }

    /**
     * Uploads the next batch of category images.
     *
     * @param lastId    cursor: only rows with category_id > lastId are considered
     * @param batchSize number of rows to process (defaults to 5, capped at 100)
     */
    public Map<String, Object> migrateBatch(int lastId, int batchSize) {
        int size = batchSize <= 0 ? DEFAULT_BATCH_SIZE : Math.min(batchSize, MAX_BATCH_SIZE);
        String s3BaseUrl = s3BaseUrl();
        String s3UrlPattern = s3BaseUrl + "%";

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
                String uploadedUrl = sourceUrl.startsWith(s3BaseUrl)
                        ? sourceUrl
                        : uploadImageToS3(sourceUrl, categoryId);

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

    /** True when the URL already points at this bucket. */
    public boolean isAlreadyUploaded(String url) {
        return url != null && url.startsWith(s3BaseUrl());
    }

    /** Uploads one source image and returns its public S3 URL. */
    public String uploadImage(String sourceUrl, int categoryId) {
        return uploadImageToS3(sourceUrl, categoryId);
    }

    private String s3BaseUrl() {
        return "https://" + s3Bucket + ".s3." + s3Region + ".amazonaws.com/";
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

    /**
     * Downloads the source image and uploads it to S3, following the
     * merchants/{id}/images/{uuid}.{ext} pattern used elsewhere in the project.
     * Category images use categories/{id}/images/{uuid}.{ext}.
     */
    private String uploadImageToS3(String sourceUrl, int categoryId) {
        if (sourceUrl == null || sourceUrl.isBlank()) {
            return null;
        }
        try {
            URI uri = URI.create(sourceUrl.trim());
            String extension = extractExtension(uri.getPath());
            String key = "categories/" + categoryId + "/images/" + UUID.randomUUID() + extension;

            // Some hosts (e.g. Pexels) reject Java's default User-Agent with HTTP 403.
            URLConnection connection = uri.toURL().openConnection();
            connection.setRequestProperty("User-Agent",
                    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
                            + "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36");
            connection.setConnectTimeout(15_000);
            connection.setReadTimeout(30_000);

            try (InputStream in = connection.getInputStream()) {
                byte[] bytes = in.readAllBytes();
                String contentType = URLConnection.guessContentTypeFromName("file" + extension);
                if (contentType == null) {
                    contentType = "image/jpeg";
                }

                PutObjectRequest putRequest = PutObjectRequest.builder()
                        .bucket(s3Bucket)
                        .key(key)
                        .contentType(contentType)
                        .build();

                s3Client.putObject(putRequest, RequestBody.fromBytes(bytes));
            }

            return "https://" + s3Bucket + ".s3." + s3Region + ".amazonaws.com/" + key;
        } catch (Exception ex) {
            throw new IllegalStateException(
                    "Failed uploading image for categoryId=" + categoryId + " from " + sourceUrl, ex);
        }
    }

    private String extractExtension(String path) {
        if (path == null) {
            return ".jpg";
        }
        int dot = path.lastIndexOf('.');
        int slash = path.lastIndexOf('/');
        if (dot > slash && dot < path.length() - 1) {
            String ext = path.substring(dot + 1)
                    .toLowerCase(Locale.ROOT)
                    .replaceAll("[^a-z0-9]", "");
            if (!ext.isEmpty() && ext.length() <= 5) {
                return "." + ext;
            }
        }
        return ".jpg";
    }
}
