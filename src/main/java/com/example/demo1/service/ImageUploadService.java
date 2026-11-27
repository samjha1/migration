package com.example.demo1.service;

import java.io.InputStream;
import java.net.URI;
import java.net.URLConnection;
import java.util.Locale;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

/**
 * Shared helper for downloading a remote image and uploading it to S3.
 *
 * Used by both category and product image migration so the upload logic
 * (User-Agent, timeouts, extension detection, public URL format) lives in one
 * place.
 */
@Service
public class ImageUploadService {

    private final S3Client s3Client;
    private final String s3Bucket;
    private final String s3Region;

    public ImageUploadService(
            S3Client s3Client,
            @Value("${aws.s3.bucket-name}") String s3Bucket,
            @Value("${aws.s3.region}") String s3Region) {
        this.s3Client = s3Client;
        this.s3Bucket = s3Bucket;
        this.s3Region = s3Region;
    }

    /** True when the URL already points at this bucket. */
    public boolean isAlreadyUploaded(String url) {
        return url != null && url.startsWith(s3BaseUrl());
    }

    /** Public base URL of the bucket, including the trailing slash. */
    public String s3BaseUrl() {
        return "https://" + s3Bucket + ".s3." + s3Region + ".amazonaws.com/";
    }

    /**
     * Downloads sourceUrl and stores it under keyPrefix/{uuid}.{ext}.
     *
     * @return the public S3 URL of the uploaded object
     */
    public String upload(String sourceUrl, String keyPrefix) {
        if (sourceUrl == null || sourceUrl.isBlank()) {
            return null;
        }
        try {
            URI uri = URI.create(sourceUrl.trim());
            String extension = extractExtension(uri.getPath());
            String key = keyPrefix + "/" + UUID.randomUUID() + extension;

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

            return s3BaseUrl() + key;
        } catch (Exception ex) {
            throw new IllegalStateException("Failed uploading image from " + sourceUrl, ex);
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
