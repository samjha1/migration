package com.example.demo1.service;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import javax.sql.DataSource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import jakarta.annotation.PostConstruct;

/**
 * Migrates customer records from the MySQL {@code users} table (role = 'customer')
 * into PostgreSQL:
 *
 *   - jippy_customer_and_order.customer                (co clone database)
 *   - jippy_customer_and_order.customer_delivery_addresses
 *   - jippy_fm.users                                   (fm clone database)
 *
 * Important identity rules:
 *   MySQL users.id          -> customer_migration_tracking.source_id
 *   MySQL users.firebase_id -> customer.source_customer_id  (NEVER regenerated)
 *   customer.customer_id    -> jippy_fm.users.user_id
 *   customer.customer_id    -> customer_delivery_addresses.customer_id
 *
 * Customer + addresses are written in a single co-clone transaction. The login
 * row lives in a different database, so it is written afterwards; the tracking
 * table is only marked SUCCESS after the login row exists. Everything is
 * idempotent, so retries and re-runs never create duplicates.
 */
@Service
public class CustomerMigrationService {

    private static final Logger log = LoggerFactory.getLogger(CustomerMigrationService.class);

    private static final String SOURCE_SYSTEM = "MYSQL";
    private static final String SOURCE_TABLE = "users";

    private static final String PENDING = "PENDING";
    private static final String IN_PROGRESS = "IN_PROGRESS";
    private static final String SUCCESS = "SUCCESS";
    private static final String FAILED = "FAILED";
    private static final String SKIPPED = "SKIPPED";
    private static final String CONFLICT = "CONFLICT";

    private static final int DEFAULT_BATCH_SIZE = 100;
    private static final int MAX_BATCH_SIZE = 500;

    private static final String SOURCE_SELECT = """
            SELECT id,
                   firebase_id,
                   shippingAddress AS shipping_address,
                   firstName AS first_name,
                   lastName AS last_name,
                   email,
                   phoneNumber AS phone_number,
                   password,
                   referral_code,
                   profilePictureURL AS profile_picture_url,
                   createdAt AS created_at,
                   COALESCE(_updated_at, createdAt) AS updated_at,
                   active,
                   isActive AS is_active
            FROM users
            WHERE role = 'customer'
            """;

    private final JdbcTemplate sourceJdbcTemplate;
    private final JdbcTemplate targetJdbcTemplate;
    private final JdbcTemplate loginJdbcTemplate;
    private final TransactionTemplate targetTransaction;
    private final ObjectMapper objectMapper = new ObjectMapper();

    private volatile Integer newStatusId;
    private volatile Map<String, Integer> cityLookup;
    private volatile Map<String, Integer> areaLookup;

    public CustomerMigrationService(
            @Qualifier("sourceDataSource") DataSource sourceDataSource,
            @Qualifier("coCloneDataSource") DataSource coCloneDataSource,
            @Qualifier("fmCloneDataSource") DataSource fmCloneDataSource) {
        this.sourceJdbcTemplate = new JdbcTemplate(sourceDataSource);
        this.targetJdbcTemplate = new JdbcTemplate(coCloneDataSource);
        this.loginJdbcTemplate = new JdbcTemplate(fmCloneDataSource);
        this.targetTransaction = new TransactionTemplate(
                new DataSourceTransactionManager(coCloneDataSource));
    }

    @PostConstruct
    public void init() {
        try {
            ensureDestinationSchema();
        } catch (Exception ex) {
            log.warn("Could not prepare customer migration schema on startup: {}", rootMessage(ex));
        }
    }

    /**
     * Makes sure the tracking table and the source_customer_id column exist.
     * The column is added with IF NOT EXISTS, so an environment that already has
     * it is left untouched.
     */
    public void ensureDestinationSchema() {
        targetJdbcTemplate.execute("""
                ALTER TABLE jippy_customer_and_order.customer
                ADD COLUMN IF NOT EXISTS source_customer_id varchar(255)
                """);
        targetJdbcTemplate.execute("""
                CREATE INDEX IF NOT EXISTS idx_customer_source_customer_id
                ON jippy_customer_and_order.customer (source_customer_id)
                """);
        targetJdbcTemplate.execute("""
                CREATE TABLE IF NOT EXISTS jippy_customer_and_order.customer_migration_tracking (
                    migration_id bigserial PRIMARY KEY,
                    source_system varchar(50) NOT NULL,
                    source_table varchar(100) NOT NULL,
                    source_id bigint NOT NULL,
                    source_customer_id varchar(255),
                    destination_customer_id integer,
                    status varchar(20) NOT NULL,
                    attempt_count integer NOT NULL DEFAULT 0,
                    error_message text,
                    started_at timestamp,
                    completed_at timestamp,
                    created_at timestamp DEFAULT CURRENT_TIMESTAMP,
                    updated_at timestamp DEFAULT CURRENT_TIMESTAMP,
                    CONSTRAINT uq_customer_migration_source
                        UNIQUE (source_system, source_table, source_id)
                )
                """);
        targetJdbcTemplate.execute("""
                CREATE INDEX IF NOT EXISTS idx_customer_migration_status
                ON jippy_customer_and_order.customer_migration_tracking (status)
                """);
    }

    /* ======================================================================
       BATCH MIGRATION
       ====================================================================== */

    public Map<String, Object> migrateBatch(long lastId, int batchSize,
                                            boolean dryRun, boolean retryFailed) {
        int size = batchSize <= 0 ? DEFAULT_BATCH_SIZE : Math.min(batchSize, MAX_BATCH_SIZE);

        List<Map<String, Object>> rows = sourceJdbcTemplate.queryForList(
                SOURCE_SELECT + " AND id > ? ORDER BY id LIMIT ?",
                lastId, size + 1);

        boolean hasMore = rows.size() > size;
        if (hasMore) {
            rows = new ArrayList<>(rows.subList(0, size));
        }

        Map<String, Object> result = newBatchResult(dryRun, size);
        long newLastId = lastId;

        for (Map<String, Object> row : rows) {
            newLastId = ((Number) row.get("id")).longValue();
            processRow(row, dryRun, retryFailed, false, result);
        }

        result.put("lastId", newLastId);
        result.put("hasMore", hasMore);
        result.put("message", hasMore
                ? "Customer batch migrated. Call again with lastId=" + newLastId
                : "Customer migration reached the end of the source table");
        return result;
    }

    public Map<String, Object> migrateSingle(long mysqlUserId, boolean dryRun) {
        List<Map<String, Object>> rows = sourceJdbcTemplate.queryForList(
                SOURCE_SELECT + " AND id = ?", mysqlUserId);

        Map<String, Object> result = newBatchResult(dryRun, 1);
        if (rows.isEmpty()) {
            result.put("message", "Source user " + mysqlUserId
                    + " was not found or is not a customer");
            return result;
        }

        processRow(rows.get(0), dryRun, true, true, result);
        result.put("lastId", mysqlUserId);
        result.put("hasMore", false);
        result.put("message", "Single customer migration finished");
        return result;
    }

    public Map<String, Object> retryFailed(int batchSize) {
        int size = batchSize <= 0 ? DEFAULT_BATCH_SIZE : Math.min(batchSize, MAX_BATCH_SIZE);

        List<Long> sourceIds = targetJdbcTemplate.queryForList("""
                SELECT source_id
                FROM jippy_customer_and_order.customer_migration_tracking
                WHERE source_system = ? AND source_table = ? AND status IN (?, ?)
                ORDER BY source_id
                LIMIT ?
                """, Long.class, SOURCE_SYSTEM, SOURCE_TABLE, FAILED, CONFLICT, size);

        Map<String, Object> result = newBatchResult(false, size);
        for (Long sourceId : sourceIds) {
            List<Map<String, Object>> rows = sourceJdbcTemplate.queryForList(
                    SOURCE_SELECT + " AND id = ?", sourceId);

            if (rows.isEmpty()) {
                markTracking(sourceId, null, FAILED,
                        "Source customer no longer exists in MySQL", null);
                increment(result, FAILED);
                result.put("processed", toInt(result.get("processed")) + 1);
                continue;
            }
            processRow(rows.get(0), false, true, true, result);
        }

        result.put("lastId", 0);
        result.put("hasMore", sourceIds.size() >= size);
        result.put("message", "Retried " + sourceIds.size() + " failed customer(s)");
        return result;
    }

    /* ======================================================================
       CORE PER-CUSTOMER LOGIC
       ====================================================================== */

    private void processRow(Map<String, Object> row, boolean dryRun,
                            boolean retryFailed, boolean force,
                            Map<String, Object> result) {
        long sourceId = ((Number) row.get("id")).longValue();
        String firebaseId = trimToNull(row.get("firebase_id"));
        String phone = trimToNull(row.get("phone_number"));
        String email = trimToNull(row.get("email"));

        result.put("processed", toInt(result.get("processed")) + 1);

        String previousStatus = getTrackingStatus(sourceId);
        if (!dryRun && !force) {
            if (SUCCESS.equals(previousStatus)) {
                increment(result, SKIPPED);
                addOutcome(result, sourceId, firebaseId, SKIPPED,
                        "Already migrated", null);
                return;
            }
            if ((FAILED.equals(previousStatus) || CONFLICT.equals(previousStatus)
                    || SKIPPED.equals(previousStatus)) && !retryFailed) {
                increment(result, SKIPPED);
                addOutcome(result, sourceId, firebaseId, SKIPPED,
                        "Previously " + previousStatus + "; retryFailed=false", null);
                return;
            }
        }

        ParsedAddresses parsed = parseAddresses(row.get("shipping_address"));

        if (dryRun) {
            dryRunRow(row, sourceId, firebaseId, phone, email, parsed, result);
            return;
        }

        upsertStart(sourceId, firebaseId);

        try {
            if (firebaseId == null) {
                throw new MigrationFailure(CONFLICT,
                        "Missing firebase_id; cannot preserve historical order mapping");
            }
            if (phone == null) {
                throw new MigrationFailure(FAILED, "Missing phoneNumber");
            }

            Long duplicateSource = findOtherSuccessfulSource(firebaseId, sourceId);
            if (duplicateSource != null) {
                throw new MigrationFailure(CONFLICT,
                        "firebase_id already migrated from source id " + duplicateSource);
            }

            Timestamp createdAt = toTimestamp(row.get("created_at"));
            Timestamp updatedAt = toTimestamp(row.get("updated_at"));
            if (createdAt == null) {
                createdAt = Timestamp.valueOf(LocalDateTime.now());
            }
            if (updatedAt == null) {
                updatedAt = createdAt;
            }

            final String firstName = safeName(row.get("first_name"), row.get("last_name"));
            final String lastName = truncate(trimToNull(row.get("last_name")), 50);
            final String safeEmail = truncate(email, 100);
            final String sourceCustomerId = firebaseId;
            final Integer statusId = resolveNewStatusId();
            final String referralCode = truncate(trimToNull(row.get("referral_code")), 20);
            final String profilePic = truncate(trimToNull(row.get("profile_picture_url")), 500);
            final char activeFlag = isActive(row) ? 'Y' : 'N';
            final String password = trimToNull(row.get("password"));
            final Timestamp created = createdAt;
            final Timestamp updated = updatedAt;
            final java.util.List<AddressData> addresses = parsed.valid;

            Integer customerId = targetTransaction.execute(tx -> {
                Integer cid = findCustomerBySource(sourceCustomerId);
                if (cid == null) {
                    Integer phoneOwner = findCustomerIdByPhone(phone);
                    if (phoneOwner != null) {
                        throw new MigrationFailure(CONFLICT,
                                "phone_number already belongs to customer " + phoneOwner);
                    }
                    if (safeEmail != null) {
                        Integer emailOwner = findCustomerIdByEmail(safeEmail);
                        if (emailOwner != null) {
                            throw new MigrationFailure(CONFLICT,
                                    "email already belongs to customer " + emailOwner);
                        }
                    }
                    cid = insertCustomer(firstName, lastName, safeEmail, phone, statusId,
                            referralCode, profilePic, sourceCustomerId, created, updated);
                }

                if (countAddresses(cid) == 0) {
                    for (AddressData address : addresses) {
                        insertAddress(cid, address);
                    }
                }
                return cid;
            });

            String loginConflict = upsertLogin(customerId, phone, password, activeFlag,
                    created, updated);
            if (loginConflict != null) {
                throw new MigrationFailure(CONFLICT, loginConflict);
            }

            markTracking(sourceId, customerId, SUCCESS, null, sourceCustomerId);
            increment(result, SUCCESS);
            addOutcome(result, sourceId, sourceCustomerId, SUCCESS, null, customerId);
            if (!parsed.errors.isEmpty()) {
                result.put("addressWarnings", mergeWarnings(result, sourceId, parsed.errors));
            }
            log.info("Migrated customer sourceId={} -> customerId={}", sourceId, customerId);
        } catch (MigrationFailure failure) {
            markTracking(sourceId, null, failure.status, failure.getMessage(), firebaseId);
            increment(result, failure.status);
            addOutcome(result, sourceId, firebaseId, failure.status,
                    failure.getMessage(), null);
            log.warn("Customer sourceId={} -> {}: {}", sourceId, failure.status,
                    failure.getMessage());
        } catch (Exception ex) {
            markTracking(sourceId, null, FAILED, rootMessage(ex), firebaseId);
            increment(result, FAILED);
            addOutcome(result, sourceId, firebaseId, FAILED, rootMessage(ex), null);
            log.error("Customer sourceId={} failed: {}", sourceId, rootMessage(ex));
        }
    }

    private void dryRunRow(Map<String, Object> row, long sourceId, String firebaseId,
                           String phone, String email, ParsedAddresses parsed,
                           Map<String, Object> result) {
        try {
            if (firebaseId == null) {
                increment(result, CONFLICT);
                addOutcome(result, sourceId, null, CONFLICT,
                        "Missing firebase_id", null);
                return;
            }
            if (phone == null) {
                increment(result, FAILED);
                addOutcome(result, sourceId, firebaseId, FAILED,
                        "Missing phoneNumber", null);
                return;
            }

            Integer existingBySource = findCustomerBySource(firebaseId);
            if (existingBySource != null) {
                increment(result, SKIPPED);
                addOutcome(result, sourceId, firebaseId, SKIPPED,
                        "Customer already exists (customerId=" + existingBySource + ")",
                        existingBySource);
                return;
            }

            Integer phoneOwner = findCustomerIdByPhone(phone);
            if (phoneOwner != null) {
                increment(result, CONFLICT);
                addOutcome(result, sourceId, firebaseId, CONFLICT,
                        "phone_number already belongs to customer " + phoneOwner, null);
                return;
            }
            if (email != null) {
                Integer emailOwner = findCustomerIdByEmail(email);
                if (emailOwner != null) {
                    increment(result, CONFLICT);
                    addOutcome(result, sourceId, firebaseId, CONFLICT,
                            "email already belongs to customer " + emailOwner, null);
                    return;
                }
            }

            List<Map<String, Object>> login = loginJdbcTemplate.queryForList(
                    "SELECT user_id, user_type FROM jippy_fm.users WHERE username = ? LIMIT 1",
                    phone);
            if (!login.isEmpty()) {
                increment(result, CONFLICT);
                addOutcome(result, sourceId, firebaseId, CONFLICT,
                        "Login username already used by user_type="
                                + login.get(0).get("user_type"), null);
                return;
            }

            increment(result, SUCCESS);
            addOutcome(result, sourceId, firebaseId, SUCCESS,
                    "Would insert customer with " + parsed.valid.size() + " address(es)",
                    null);
            if (!parsed.errors.isEmpty()) {
                result.put("addressWarnings", mergeWarnings(result, sourceId, parsed.errors));
            }
        } catch (Exception ex) {
            increment(result, FAILED);
            addOutcome(result, sourceId, firebaseId, FAILED, rootMessage(ex), null);
        }
    }

    /* ======================================================================
       DESTINATION WRITES
       ====================================================================== */

    private Integer findCustomerBySource(String sourceCustomerId) {
        List<Integer> ids = targetJdbcTemplate.queryForList("""
                SELECT customer_id
                FROM jippy_customer_and_order.customer
                WHERE source_customer_id = ?
                ORDER BY customer_id
                """, Integer.class, sourceCustomerId);
        if (ids.size() > 1) {
            throw new MigrationFailure(CONFLICT,
                    "Multiple destination customers share source_customer_id");
        }
        return ids.isEmpty() ? null : ids.get(0);
    }

    private Integer findCustomerIdByPhone(String phone) {
        List<Integer> ids = targetJdbcTemplate.queryForList("""
                SELECT customer_id
                FROM jippy_customer_and_order.customer
                WHERE lower(phone_number) = lower(?)
                LIMIT 1
                """, Integer.class, phone);
        return ids.isEmpty() ? null : ids.get(0);
    }

    private Integer findCustomerIdByEmail(String email) {
        List<Integer> ids = targetJdbcTemplate.queryForList("""
                SELECT customer_id
                FROM jippy_customer_and_order.customer
                WHERE lower(email) = lower(?)
                LIMIT 1
                """, Integer.class, email);
        return ids.isEmpty() ? null : ids.get(0);
    }

    private Integer insertCustomer(String firstName, String lastName, String email,
                                   String phone, Integer statusId, String referralCode,
                                   String profilePic, String sourceCustomerId,
                                   Timestamp createdAt, Timestamp updatedAt) {
        return targetJdbcTemplate.queryForObject("""
                INSERT INTO jippy_customer_and_order.customer
                (first_name, last_name, email, phone_number, customer_status_id,
                 referral_code, profile_pic_url, used_referral_code, source_customer_id,
                 created_at, created_by, updated_at, updated_by)
                VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, 0, ?, 0)
                RETURNING customer_id
                """, Integer.class,
                firstName, lastName, email, phone, statusId, referralCode, profilePic,
                sourceCustomerId, createdAt, updatedAt);
    }

    private int countAddresses(int customerId) {
        Integer count = targetJdbcTemplate.queryForObject("""
                SELECT count(*)
                FROM jippy_customer_and_order.customer_delivery_addresses
                WHERE customer_id = ?
                """, Integer.class, customerId);
        return count == null ? 0 : count;
    }

    private void insertAddress(int customerId, AddressData address) {
        Double lon = address.longitude;
        Double lat = address.latitude;

        targetJdbcTemplate.update("""
                INSERT INTO jippy_customer_and_order.customer_delivery_addresses
                (customer_id, location, door_no, building_name, lane_no, area, city,
                 customer_address_type, created_at, created_by, updated_at, updated_by)
                VALUES (?, CASE WHEN ? IS NULL THEN NULL
                                ELSE ST_SetSRID(ST_MakePoint(?, ?), 4326)::geography END,
                        ?, ?, ?, ?, ?, ?, CURRENT_TIMESTAMP, 0, CURRENT_TIMESTAMP, 0)
                """,
                customerId,
                lon, lon, lat,
                address.doorNo,
                address.buildingName,
                address.laneNo,
                address.areaId,
                address.cityId,
                address.addressType);
    }

    private String upsertLogin(int customerId, String username, String password,
                               char activeFlag, Timestamp createdAt, Timestamp updatedAt) {
        List<Map<String, Object>> existing = loginJdbcTemplate.queryForList("""
                SELECT users_id, user_id, user_type
                FROM jippy_fm.users
                WHERE username = ?
                LIMIT 1
                """, username);

        if (!existing.isEmpty()) {
            Map<String, Object> login = existing.get(0);
            int userId = ((Number) login.get("user_id")).intValue();
            String userType = String.valueOf(login.get("user_type"));
            if (userId == customerId && "CUSTOMER".equalsIgnoreCase(userType)) {
                return null;
            }
            return "Login username '" + username + "' already used by user_type="
                    + userType + " user_id=" + userId;
        }

        loginJdbcTemplate.update("""
                INSERT INTO jippy_fm.users
                (username, password, user_id, is_active, user_type,
                 created_at, created_by, updated_at, updated_by)
                VALUES (?, ?, ?, ?, 'CUSTOMER', ?, 0, ?, 0)
                """, username, password, customerId, String.valueOf(activeFlag),
                createdAt, updatedAt);
        return null;
    }

    /* ======================================================================
       TRACKING
       ====================================================================== */

    private void upsertStart(long sourceId, String firebaseId) {
        targetJdbcTemplate.update("""
                INSERT INTO jippy_customer_and_order.customer_migration_tracking
                (source_system, source_table, source_id, source_customer_id, status,
                 attempt_count, started_at, created_at, updated_at)
                VALUES (?, ?, ?, ?, 'IN_PROGRESS', 1, CURRENT_TIMESTAMP,
                        CURRENT_TIMESTAMP, CURRENT_TIMESTAMP)
                ON CONFLICT (source_system, source_table, source_id) DO UPDATE SET
                    status = 'IN_PROGRESS',
                    attempt_count = customer_migration_tracking.attempt_count + 1,
                    source_customer_id = EXCLUDED.source_customer_id,
                    started_at = CURRENT_TIMESTAMP,
                    updated_at = CURRENT_TIMESTAMP
                """, SOURCE_SYSTEM, SOURCE_TABLE, sourceId, firebaseId);
    }

    private void markTracking(long sourceId, Integer destinationCustomerId,
                              String status, String errorMessage, String firebaseId) {
        targetJdbcTemplate.update("""
                UPDATE jippy_customer_and_order.customer_migration_tracking
                SET status = ?,
                    destination_customer_id = ?,
                    error_message = ?,
                    source_customer_id = COALESCE(source_customer_id, ?),
                    completed_at = CURRENT_TIMESTAMP,
                    updated_at = CURRENT_TIMESTAMP
                WHERE source_system = ? AND source_table = ? AND source_id = ?
                """, status, destinationCustomerId, errorMessage, firebaseId,
                SOURCE_SYSTEM, SOURCE_TABLE, sourceId);
    }

    private String getTrackingStatus(long sourceId) {
        List<String> statuses = targetJdbcTemplate.queryForList("""
                SELECT status
                FROM jippy_customer_and_order.customer_migration_tracking
                WHERE source_system = ? AND source_table = ? AND source_id = ?
                """, String.class, SOURCE_SYSTEM, SOURCE_TABLE, sourceId);
        return statuses.isEmpty() ? null : statuses.get(0);
    }

    private Long findOtherSuccessfulSource(String firebaseId, long sourceId) {
        List<Long> ids = targetJdbcTemplate.queryForList("""
                SELECT source_id
                FROM jippy_customer_and_order.customer_migration_tracking
                WHERE source_system = ? AND source_table = ?
                  AND source_customer_id = ? AND source_id <> ? AND status = ?
                LIMIT 1
                """, Long.class, SOURCE_SYSTEM, SOURCE_TABLE, firebaseId, sourceId, SUCCESS);
        return ids.isEmpty() ? null : ids.get(0);
    }

    public Map<String, Object> status() {
        Map<String, Object> response = new LinkedHashMap<>();

        int total = 0;
        try {
            Integer sourceTotal = sourceJdbcTemplate.queryForObject(
                    "SELECT count(*) FROM users WHERE role = 'customer'", Integer.class);
            total = sourceTotal == null ? 0 : sourceTotal;
        } catch (Exception ex) {
            response.put("sourceWarning", "Could not read source count: " + rootMessage(ex));
        }

        Map<String, Integer> byStatus = new HashMap<>();
        List<Map<String, Object>> rows = targetJdbcTemplate.queryForList("""
                SELECT status, count(*) AS total
                FROM jippy_customer_and_order.customer_migration_tracking
                GROUP BY status
                """);
        for (Map<String, Object> row : rows) {
            byStatus.put(String.valueOf(row.get("status")),
                    ((Number) row.get("total")).intValue());
        }

        int success = byStatus.getOrDefault(SUCCESS, 0);
        int failed = byStatus.getOrDefault(FAILED, 0);
        int conflict = byStatus.getOrDefault(CONFLICT, 0);
        int skipped = byStatus.getOrDefault(SKIPPED, 0);
        int inProgress = byStatus.getOrDefault(IN_PROGRESS, 0);
        int attempted = success + failed + conflict + skipped + inProgress;

        response.put("totalSourceCustomers", total);
        response.put("successCount", success);
        response.put("failedCount", failed);
        response.put("skippedCount", skipped);
        response.put("conflictCount", conflict);
        response.put("pendingCount", Math.max(total - attempted, 0));
        response.put("inProgressCount", inProgress);
        response.put("attemptedCount", attempted);
        return response;
    }

    public Map<String, Object> failed(int limit) {
        int size = limit <= 0 ? DEFAULT_BATCH_SIZE : Math.min(limit, MAX_BATCH_SIZE);
        List<Map<String, Object>> rows = targetJdbcTemplate.queryForList("""
                SELECT source_id, destination_customer_id, status, attempt_count,
                       error_message, updated_at
                FROM jippy_customer_and_order.customer_migration_tracking
                WHERE source_system = ? AND source_table = ? AND status IN (?, ?)
                ORDER BY source_id
                LIMIT ?
                """, SOURCE_SYSTEM, SOURCE_TABLE, FAILED, CONFLICT, size);
        return Map.of("count", rows.size(), "records", rows);
    }

    /* ======================================================================
       SHIPPING ADDRESS PARSING (PostGIS)
       ====================================================================== */

    private ParsedAddresses parseAddresses(Object rawJson) {
        ParsedAddresses parsed = new ParsedAddresses();
        String json = trimToNull(rawJson);
        if (json == null) {
            return parsed;
        }

        JsonNode root;
        try {
            root = objectMapper.readTree(json);
        } catch (Exception ex) {
            parsed.errors.add("Invalid shippingAddress JSON: " + rootMessage(ex));
            return parsed;
        }

        if (root == null || root.isNull()) {
            return parsed;
        }

        List<JsonNode> nodes = new ArrayList<>();
        if (root.isArray()) {
            root.forEach(nodes::add);
        } else if (root.isObject()) {
            nodes.add(root);
        } else {
            parsed.errors.add("shippingAddress is not a JSON array/object");
            return parsed;
        }

        for (JsonNode node : nodes) {
            if (node == null || !node.isObject()) {
                parsed.errors.add("Skipped non-object address entry");
                continue;
            }

            Double latitude = number(node, "latitude");
            Double longitude = number(node, "longitude");
            JsonNode location = node.get("location");
            if (location != null && location.isObject()) {
                if (latitude == null) {
                    latitude = number(location, "latitude");
                }
                if (longitude == null) {
                    longitude = number(location, "longitude");
                }
            }

            String address = text(node, "address");
            String locality = text(node, "locality");
            String landmark = text(node, "landmark");
            String cityText = text(node, "city");
            String addressAs = text(node, "addressAs");
            String label = text(node, "label");

            String buildingName = truncate(
                    address != null ? address : locality, 500);
            String addressType = truncate(
                    addressAs != null ? addressAs : (label != null ? label : "HOME"), 20);
            if (addressType != null) {
                addressType = addressType.toUpperCase(Locale.ROOT);
            }

            Integer cityId = resolveCity(cityText, locality);
            Integer areaId = resolveArea(locality, cityText);

            AddressData data = new AddressData();
            data.buildingName = buildingName;
            data.laneNo = null;
            data.doorNo = null;
            data.addressType = addressType;
            data.cityId = cityId;
            data.areaId = areaId;

            if (latitude != null && longitude != null) {
                if (latitude < -90 || latitude > 90
                        || longitude < -180 || longitude > 180) {
                    parsed.errors.add("Invalid coordinates lat=" + latitude
                            + " lon=" + longitude);
                } else {
                    data.latitude = latitude;
                    data.longitude = longitude;
                }
            } else if (latitude != null || longitude != null) {
                parsed.errors.add("Incomplete coordinates; address stored without location");
            }

            if (buildingName == null && addressType == null && data.latitude == null) {
                parsed.errors.add("Address entry has no usable data; skipped");
                continue;
            }

            parsed.valid.add(data);
        }
        return parsed;
    }

    private Integer resolveCity(String cityText, String locality) {
        Map<String, Integer> lookup = cityLookup();
        Integer direct = lookup.get(normalize(cityText));
        if (direct != null) {
            return direct;
        }
        if (locality != null) {
            String haystack = locality.toLowerCase(Locale.ROOT);
            for (Map.Entry<String, Integer> entry : lookup.entrySet()) {
                if (!entry.getKey().isEmpty() && haystack.contains(entry.getKey())) {
                    return entry.getValue();
                }
            }
        }
        return null;
    }

    private Integer resolveArea(String locality, String cityText) {
        Map<String, Integer> lookup = areaLookup();
        String haystack = locality != null ? locality.toLowerCase(Locale.ROOT)
                : (cityText != null ? cityText.toLowerCase(Locale.ROOT) : null);
        if (haystack == null) {
            return null;
        }
        for (Map.Entry<String, Integer> entry : lookup.entrySet()) {
            if (!entry.getKey().isEmpty() && haystack.contains(entry.getKey())) {
                return entry.getValue();
            }
        }
        return null;
    }

    private Map<String, Integer> cityLookup() {
        Map<String, Integer> local = cityLookup;
        if (local == null) {
            local = new HashMap<>();
            for (Map<String, Object> row : loginJdbcTemplate.queryForList(
                    "SELECT city_id, city_name FROM jippy_fm.city")) {
                Integer id = ((Number) row.get("city_id")).intValue();
                local.put(normalize(String.valueOf(row.get("city_name"))), id);
            }
            cityLookup = local;
        }
        return local;
    }

    private Map<String, Integer> areaLookup() {
        Map<String, Integer> local = areaLookup;
        if (local == null) {
            local = new HashMap<>();
            for (Map<String, Object> row : loginJdbcTemplate.queryForList(
                    "SELECT area_id, area_name FROM jippy_fm.area")) {
                Integer id = ((Number) row.get("area_id")).intValue();
                local.put(normalize(String.valueOf(row.get("area_name"))), id);
            }
            areaLookup = local;
        }
        return local;
    }

    private Integer resolveNewStatusId() {
        Integer local = newStatusId;
        if (local == null) {
            List<Integer> ids = targetJdbcTemplate.queryForList("""
                    SELECT customer_status_id
                    FROM jippy_customer_and_order.customer_status
                    WHERE status_name = 'NEW'
                    LIMIT 1
                    """, Integer.class);
            local = ids.isEmpty() ? null : ids.get(0);
            newStatusId = local;
        }
        return local;
    }

    /* ======================================================================
       SMALL HELPERS
       ====================================================================== */

    private Map<String, Object> newBatchResult(boolean dryRun, int batchSize) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("dryRun", dryRun);
        result.put("batchSize", batchSize);
        result.put("processed", 0);
        result.put("success", 0);
        result.put("failed", 0);
        result.put("skipped", 0);
        result.put("conflict", 0);
        result.put("outcomes", new ArrayList<Map<String, Object>>());
        return result;
    }

    private void increment(Map<String, Object> result, String status) {
        int failed = toInt(result.get("failed"));
        int skipped = toInt(result.get("skipped"));
        int conflict = toInt(result.get("conflict"));
        int success = toInt(result.get("success"));
        switch (status) {
            case SUCCESS -> success++;
            case FAILED -> failed++;
            case SKIPPED -> skipped++;
            case CONFLICT -> conflict++;
            default -> { }
        }
        result.put("success", success);
        result.put("failed", failed);
        result.put("skipped", skipped);
        result.put("conflict", conflict);
    }

    @SuppressWarnings("unchecked")
    private void addOutcome(Map<String, Object> result, long sourceId, String firebaseId,
                            String status, String note, Integer customerId) {
        Map<String, Object> outcome = new LinkedHashMap<>();
        outcome.put("sourceId", sourceId);
        outcome.put("firebaseId", firebaseId);
        outcome.put("status", status);
        if (customerId != null) {
            outcome.put("customerId", customerId);
        }
        if (note != null) {
            outcome.put("note", note);
        }
        ((List<Map<String, Object>>) result.get("outcomes")).add(outcome);
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> mergeWarnings(Map<String, Object> result,
                                                    long sourceId, List<String> warnings) {
        Map<String, Object> entry = new LinkedHashMap<>();
        entry.put("sourceId", sourceId);
        entry.put("warnings", warnings);
        List<Map<String, Object>> existing =
                (List<Map<String, Object>>) result.getOrDefault("addressWarnings",
                        new ArrayList<Map<String, Object>>());
        existing.add(entry);
        return existing;
    }

    private boolean isActive(Map<String, Object> row) {
        Object active = row.get("active");
        if (active != null) {
            return truthy(active);
        }
        return truthy(row.get("is_active"));
    }

    private boolean truthy(Object value) {
        if (value instanceof Boolean b) {
            return b;
        }
        if (value instanceof Number n) {
            return n.intValue() != 0;
        }
        if (value instanceof String s) {
            return "1".equals(s) || "Y".equalsIgnoreCase(s) || "true".equalsIgnoreCase(s);
        }
        return false;
    }

    private String safeName(Object first, Object last) {
        String firstName = truncate(trimToNull(first), 50);
        if (firstName != null) {
            return firstName;
        }
        String lastName = truncate(trimToNull(last), 50);
        return lastName != null ? lastName : "Customer";
    }

    private String trimToNull(Object value) {
        if (value == null) {
            return null;
        }
        String s = value.toString().trim();
        return s.isEmpty() ? null : s;
    }

    private String truncate(String value, int max) {
        if (value == null) {
            return null;
        }
        return value.length() <= max ? value : value.substring(0, max);
    }

    private String normalize(String value) {
        return value == null ? "" : value.trim().toLowerCase(Locale.ROOT);
    }

    private Double number(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        if (value.isNumber()) {
            return value.asDouble();
        }
        try {
            return Double.valueOf(value.asText());
        } catch (NumberFormatException ex) {
            return null;
        }
    }

    private String text(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            return null;
        }
        String s = value.asText();
        return s == null || s.trim().isEmpty() ? null : s.trim();
    }

    private Timestamp toTimestamp(Object value) {
        if (value == null) {
            return null;
        }
        if (value instanceof Timestamp ts) {
            return ts;
        }
        if (value instanceof java.util.Date date) {
            return new Timestamp(date.getTime());
        }
        if (value instanceof LocalDateTime ldt) {
            return Timestamp.valueOf(ldt);
        }
        return null;
    }

    private int toInt(Object value) {
        return value instanceof Number n ? n.intValue() : 0;
    }

    private String rootMessage(Throwable ex) {
        Throwable cause = ex;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause.getMessage() != null ? cause.getMessage()
                : cause.getClass().getSimpleName();
    }

    private static class ParsedAddresses {
        final List<AddressData> valid = new ArrayList<>();
        final List<String> errors = new ArrayList<>();
    }

    private static class AddressData {
        String doorNo;
        String buildingName;
        String laneNo;
        String addressType;
        Integer cityId;
        Integer areaId;
        Double latitude;
        Double longitude;
    }

    private static class MigrationFailure extends RuntimeException {
        final String status;

        MigrationFailure(String status, String message) {
            super(message);
            this.status = status;
        }
    }
}
