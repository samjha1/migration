package com.example.demo1.controller;

import java.util.Map;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.example.demo1.service.CustomerMigrationService;

/**
 * Customer migration API (MySQL users -> PostgreSQL customer / login / address).
 *
 * Endpoints:
 *   POST /api/migration/customers            -> migrate one batch (call again with lastId)
 *   POST /api/migration/customers/{id}       -> migrate/re-run one customer by MySQL users.id
 *   GET  /api/migration/customers/status     -> counts based on customer.source_customer_id
 *   GET  /api/migration/customers/failed     -> source customers not migrated yet
 *   POST /api/migration/customers/retry      -> re-run source customers not migrated yet
 *
 * Body for POST /api/migration/customers (all optional):
 *   { "batchSize": 100, "dryRun": false, "lastId": 0 }
 *
 * "retryFailed" is still accepted for backwards compatibility but has no
 * effect: re-runs always update existing records.
 */
@RestController
@RequestMapping("/api/migration/customers")
public class CustomerMigrationController {

    private final CustomerMigrationService customerMigrationService;

    public CustomerMigrationController(CustomerMigrationService customerMigrationService) {
        this.customerMigrationService = customerMigrationService;
    }

    @PostMapping
    public ResponseEntity<Map<String, Object>> migrate(
            @RequestBody(required = false) Map<String, Object> body) {

        long lastId = longValue(body, "lastId", 0);
        int batchSize = intValue(body, "batchSize", 100);
        boolean dryRun = boolValue(body, "dryRun", false);

        return ResponseEntity.ok(
                customerMigrationService.migrateBatch(lastId, batchSize, dryRun));
    }

    @PostMapping("/{mysqlUserId}")
    public ResponseEntity<Map<String, Object>> migrateOne(
            @PathVariable long mysqlUserId,
            @RequestBody(required = false) Map<String, Object> body) {

        boolean dryRun = boolValue(body, "dryRun", false);
        return ResponseEntity.ok(customerMigrationService.migrateSingle(mysqlUserId, dryRun));
    }

    @GetMapping("/status")
    public ResponseEntity<Map<String, Object>> status() {
        return ResponseEntity.ok(customerMigrationService.status());
    }

    @GetMapping("/failed")
    public ResponseEntity<Map<String, Object>> failed(
            @RequestParam(defaultValue = "100") int limit) {
        return ResponseEntity.ok(customerMigrationService.failed(limit));
    }

    @PostMapping("/retry")
    public ResponseEntity<Map<String, Object>> retry(
            @RequestBody(required = false) Map<String, Object> body) {
        int batchSize = intValue(body, "batchSize", 100);
        return ResponseEntity.ok(customerMigrationService.retryFailed(batchSize));
    }

    private int intValue(Map<String, Object> body, String key, int fallback) {
        Object value = body == null ? null : body.get(key);
        if (value instanceof Number n) {
            return n.intValue();
        }
        if (value instanceof String s) {
            try {
                return Integer.parseInt(s.trim());
            } catch (NumberFormatException ignored) {
                return fallback;
            }
        }
        return fallback;
    }

    private long longValue(Map<String, Object> body, String key, long fallback) {
        Object value = body == null ? null : body.get(key);
        if (value instanceof Number n) {
            return n.longValue();
        }
        if (value instanceof String s) {
            try {
                return Long.parseLong(s.trim());
            } catch (NumberFormatException ignored) {
                return fallback;
            }
        }
        return fallback;
    }

    private boolean boolValue(Map<String, Object> body, String key, boolean fallback) {
        Object value = body == null ? null : body.get(key);
        if (value instanceof Boolean b) {
            return b;
        }
        if (value instanceof String s) {
            return Boolean.parseBoolean(s.trim());
        }
        return fallback;
    }
}
