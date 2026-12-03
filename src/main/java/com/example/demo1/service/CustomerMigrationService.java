package com.example.demo1.service;

import java.sql.Timestamp;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import javax.sql.DataSource;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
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
 *   MySQL users.firebase_id -> customer.source_customer_id  (NEVER regenerated)
 *   customer.customer_id    -> jippy_fm.users.user_id
 *   customer.customer_id    -> customer_delivery_addresses.customer_id
 *
 * Customer + addresses are written in a single co-clone transaction. The login
 * row lives in a different database, so it is written afterwards. Re-running a
 * customer updates the existing customer, login and addresses instead of
 * creating duplicates.
 *
 * Phone numbers are stored as 10-digit local numbers: a leading 91 country code
 * is removed when present (for example 919526959500 becomes 9526959500).
 */
@Service
public class CustomerMigrationService {

    private static final Logger log = LoggerFactory.getLogger(CustomerMigrationService.class);

    private static final String SUCCESS = "SUCCESS";
    private static final String FAILED = "FAILED";
    private static final String SKIPPED = "SKIPPED";
    private static final String CONFLICT = "CONFLICT";

    private static final int DEFAULT_BATCH_SIZE = 100;
    private static final int MAX_BATCH_SIZE = 500;

    /** Country code stripped from 12-digit Indian phone numbers. */
    private static final String PHONE_COUNTRY_CODE = "91";

    /** Used when the shippingAddress JSON has no matching area/city. */
    @Value("${customer.migration.default-area-id:2}")
    private int defaultAreaId;

    @Value("${customer.migration.default-city-id:2}")
    private int defaultCityId;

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
     * Makes sure the source_customer_id column used for idempotent re-runs
     * exists. The column is added with IF NOT EXISTS, so an environment that
     * already has it is left untouched.
     *
     * The customer_migration_tracking table is intentionally not created
     * anymore. Migration state is derived from customer.source_customer_id.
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
    }

    /* ======================================================================
       BATCH MIGRATION
       ====================================================================== */

    public Map<String, Object> migrateBatch(long lastId, int batchSize, boolean dryRun) {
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
            processRow(row, dryRun, result);
        }

        result.put("lastId", newLastId);
        result.put("hasMore", hasMore);
        if (dryRun) {
            result.put("message", "Dry run only: no rows were written. "
                    + "Re-run with dryRun=false and lastId=" + lastId
                    + " to migrate this batch.");
        } else {
            result.put("message", hasMore
                    ? "Customer batch migrated. Call again with lastId=" + newLastId
                    : "Customer migration reached the end of the source table");
        }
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

        processRow(rows.get(0), dryRun, result);
        result.put("lastId", mysqlUserId);
        result.put("hasMore", false);
        if (dryRun) {
            result.put("message", "Dry run only: no rows were written for source user "
                    + mysqlUserId + ". Re-run with dryRun=false to migrate it.");
        } else {
            result.put("message", "Single customer migration finished");
        }
        return result;
    }

    /**
     * Re-runs the migration for source customers that do not yet have a
     * destination customer row. Without the old tracking table this is the
     * closest equivalent to "retry failed": every customer that is still
     * missing is attempted again.
     */
    public Map<String, Object> retryFailed(int batchSize) {
        int size = batchSize <= 0 ? DEFAULT_BATCH_SIZE : Math.min(batchSize, MAX_BATCH_SIZE);

        List<Long> sourceIds = new ArrayList<>();
        for (Map<String, Object> sourceRow : findUnmigratedSourceRows(size)) {
            sourceIds.add(((Number) sourceRow.get("id")).longValue());
        }

        Map<String, Object> result = newBatchResult(false, size);
        for (Long sourceId : sourceIds) {
            List<Map<String, Object>> rows = sourceJdbcTemplate.queryForList(
                    SOURCE_SELECT + " AND id = ?", sourceId);

            if (rows.isEmpty()) {
                increment(result, FAILED);
                result.put("processed", toInt(result.get("processed")) + 1);
                addOutcome(result, sourceId, null, FAILED,
                        "Source customer no longer exists in MySQL", null);
                continue;
            }
            processRow(rows.get(0), false, result);
        }

        result.put("lastId", 0);
        result.put("hasMore", sourceIds.size() >= size);
        result.put("message", "Retried " + sourceIds.size() + " not-migrated customer(s)");
        return result;
    }

    /* ======================================================================
       CORE PER-CUSTOMER LOGIC
       ====================================================================== */

    private void processRow(Map<String, Object> row, boolean dryRun,
                            Map<String, Object> result) {
        long sourceId = ((Number) row.get("id")).longValue();
        String firebaseId = trimToNull(row.get("firebase_id"));
        String phone = normalizePhone(trimToNull(row.get("phone_number")));
        String email = trimToNull(row.get("email"));

        result.put("processed", toInt(result.get("processed")) + 1);

        ParsedAddresses parsed = parseAddresses(row.get("shipping_address"));

        if (dryRun) {
            dryRunRow(sourceId, firebaseId, phone, email, parsed, result);
            return;
        }

        try {
            if (firebaseId == null) {
                throw new MigrationFailure(CONFLICT,
                        "Missing firebase_id; cannot preserve historical order mapping");
            }
            if (phone == null) {
                throw new MigrationFailure(FAILED, "Missing phoneNumber");
            }

            // users.createdAt / users._updated_at are varchar columns holding
            // ISO-8601 UTC values (for example 2025-10-30T07:22:04.592Z).
            // Preserve the source value; only fall back to "now" when the
            // source is actually NULL.
            Timestamp sourceCreatedAt = toTimestamp(row.get("created_at"));
            Timestamp createdAt = sourceCreatedAt != null
                    ? sourceCreatedAt
                    : Timestamp.valueOf(LocalDateTime.now());
            Timestamp updatedAt = toTimestamp(row.get("updated_at"));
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
            final List<AddressData> addresses = parsed.valid;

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
                } else {
                    Integer phoneOwner = findCustomerIdByPhone(phone);
                    if (phoneOwner != null && !phoneOwner.equals(cid)) {
                        throw new MigrationFailure(CONFLICT,
                                "phone_number already belongs to customer " + phoneOwner);
                    }
                    if (safeEmail != null) {
                        Integer emailOwner = findCustomerIdByEmail(safeEmail);
                        if (emailOwner != null && !emailOwner.equals(cid)) {
                            throw new MigrationFailure(CONFLICT,
                                    "email already belongs to customer " + emailOwner);
                        }
                    }
                    updateCustomer(cid, firstName, lastName, safeEmail, phone, statusId,
                            referralCode, profilePic, sourceCreatedAt, updated);
                }

                syncAddresses(cid, addresses);
                return cid;
            });

            String loginConflict = upsertLogin(customerId, phone, password, activeFlag,
                    created, updated);
            if (loginConflict != null) {
                throw new MigrationFailure(CONFLICT, loginConflict);
            }

            increment(result, SUCCESS);
            result.put("written", toInt(result.get("written")) + 1);
            addOutcome(result, sourceId, sourceCustomerId, SUCCESS, null, customerId);
            if (!parsed.errors.isEmpty()) {
                result.put("addressWarnings", mergeWarnings(result, sourceId, parsed.errors));
            }
            log.info("Migrated/updated customer sourceId={} -> customerId={}",
                    sourceId, customerId);
        } catch (MigrationFailure failure) {
            increment(result, failure.status);
            addOutcome(result, sourceId, firebaseId, failure.status,
                    failure.getMessage(), null);
            log.warn("Customer sourceId={} -> {}: {}", sourceId, failure.status,
                    failure.getMessage());
        } catch (Exception ex) {
            increment(result, FAILED);
            addOutcome(result, sourceId, firebaseId, FAILED, rootMessage(ex), null);
            log.error("Customer sourceId={} failed: {}", sourceId, rootMessage(ex));
        }
    }

    private void dryRunRow(long sourceId, String firebaseId,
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

            Integer phoneOwner = findCustomerIdByPhone(phone);
            if (phoneOwner != null && !phoneOwner.equals(existingBySource)) {
                increment(result, CONFLICT);
                addOutcome(result, sourceId, firebaseId, CONFLICT,
                        "phone_number already belongs to customer " + phoneOwner, null);
                return;
            }
            if (email != null) {
                Integer emailOwner = findCustomerIdByEmail(email);
                if (emailOwner != null && !emailOwner.equals(existingBySource)) {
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
                int userId = ((Number) login.get(0).get("user_id")).intValue();
                String userType = String.valueOf(login.get(0).get("user_type"));
                boolean sameCustomer = existingBySource != null
                        && userId == existingBySource
                        && "CUSTOMER".equalsIgnoreCase(userType);
                if (!sameCustomer) {
                    increment(result, CONFLICT);
                    addOutcome(result, sourceId, firebaseId, CONFLICT,
                            "Login username already used by user_type=" + userType, null);
                    return;
                }
            }

            increment(result, SUCCESS);
            String action = existingBySource == null ? "insert" : "update";
            addOutcome(result, sourceId, firebaseId, SUCCESS,
                    "Would " + action + " customer with "
                            + parsed.valid.size() + " address(es)",
                    existingBySource);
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

    private void updateCustomer(int customerId, String firstName, String lastName,
                                String email, String phone, Integer statusId,
                                String referralCode, String profilePic,
                                Timestamp sourceCreatedAt, Timestamp updatedAt) {
        targetJdbcTemplate.update("""
                UPDATE jippy_customer_and_order.customer
                SET first_name = ?,
                    last_name = ?,
                    email = ?,
                    phone_number = ?,
                    customer_status_id = ?,
                    referral_code = ?,
                    profile_pic_url = ?,
                    created_at = COALESCE(?, created_at),
                    updated_at = ?,
                    updated_by = 0
                WHERE customer_id = ?
                """, firstName, lastName, email, phone, statusId, referralCode,
                profilePic, sourceCreatedAt, updatedAt, customerId);
    }

    /**
     * Updates the addresses that already exist for the customer and inserts any
     * additional source addresses. When the source has a single address it is
     * applied to every existing row; this is what refreshes the empty duplicate
     * rows created by older migration runs.
     */
    private void syncAddresses(int customerId, List<AddressData> addresses) {
        if (addresses.isEmpty()) {
            applyDefaultAreaCity(customerId);
            return;
        }

        List<Integer> existingIds = targetJdbcTemplate.queryForList("""
                SELECT customer_address_id
                FROM jippy_customer_and_order.customer_delivery_addresses
                WHERE customer_id = ?
                ORDER BY customer_address_id
                """, Integer.class, customerId);

        if (existingIds.isEmpty()) {
            for (AddressData address : addresses) {
                insertAddress(customerId, address);
            }
            return;
        }

        for (int i = 0; i < existingIds.size(); i++) {
            AddressData address;
            if (i < addresses.size()) {
                address = addresses.get(i);
            } else if (addresses.size() == 1) {
                address = addresses.get(0);
            } else {
                address = null;
            }
            if (address != null) {
                updateAddress(existingIds.get(i), address);
            }
        }

        for (int i = existingIds.size(); i < addresses.size(); i++) {
            insertAddress(customerId, addresses.get(i));
        }
    }

    /**
     * When the source has no usable address data, keep the existing address
     * rows but fill in the configured default area/city instead of leaving
     * them NULL.
     */
    private void applyDefaultAreaCity(int customerId) {
        targetJdbcTemplate.update("""
                UPDATE jippy_customer_and_order.customer_delivery_addresses
                SET area = COALESCE(area, ?),
                    city = COALESCE(city, ?),
                    updated_at = CURRENT_TIMESTAMP,
                    updated_by = 0
                WHERE customer_id = ?
                """, defaultAreaId, defaultCityId, customerId);
    }

    private void insertAddress(int customerId, AddressData address) {
        Double lon = address.longitude;
        Double lat = address.latitude;
        Integer areaId = address.areaId != null ? address.areaId : defaultAreaId;
        Integer cityId = address.cityId != null ? address.cityId : defaultCityId;

        targetJdbcTemplate.update("""
            INSERT INTO jippy_customer_and_order.customer_delivery_addresses
            (customer_id, location, door_no, building_name, lane_no, area, city,
             customer_address_type, created_at, created_by, updated_at, updated_by)
            VALUES (
                ?,
                CASE
                    WHEN CAST(? AS DOUBLE PRECISION) IS NULL
                         OR CAST(? AS DOUBLE PRECISION) IS NULL THEN NULL
                    ELSE ST_SetSRID(
                        ST_MakePoint(
                            CAST(? AS DOUBLE PRECISION),
                            CAST(? AS DOUBLE PRECISION)
                        ),
                        4326
                    )::geography
                END,
                ?, ?, ?, ?, ?, ?,
                CURRENT_TIMESTAMP, 0, CURRENT_TIMESTAMP, 0
            )
            """,
                customerId,
                lon, lat, lon, lat,
                address.doorNo,
                address.buildingName,
                address.laneNo,
                areaId,
                cityId,
                address.addressType);
    }

    private void updateAddress(int addressId, AddressData address) {
        Double lon = address.longitude;
        Double lat = address.latitude;
        Integer areaId = address.areaId != null ? address.areaId : defaultAreaId;
        Integer cityId = address.cityId != null ? address.cityId : defaultCityId;

        targetJdbcTemplate.update("""
            UPDATE jippy_customer_and_order.customer_delivery_addresses
            SET location = CASE
                    WHEN CAST(? AS DOUBLE PRECISION) IS NULL
                         OR CAST(? AS DOUBLE PRECISION) IS NULL THEN location
                    ELSE ST_SetSRID(
                        ST_MakePoint(
                            CAST(? AS DOUBLE PRECISION),
                            CAST(? AS DOUBLE PRECISION)
                        ),
                        4326
                    )::geography
                END,
                door_no = ?,
                building_name = ?,
                lane_no = ?,
                area = ?,
                city = ?,
                customer_address_type = ?,
                updated_at = CURRENT_TIMESTAMP,
                updated_by = 0
            WHERE customer_address_id = ?
            """,
                lon, lat, lon, lat,
                address.doorNo,
                address.buildingName,
                address.laneNo,
                areaId,
                cityId,
                address.addressType,
                addressId);
    }

    private String upsertLogin(int customerId, String username, String password,
                               char activeFlag, Timestamp createdAt, Timestamp updatedAt) {
        List<Map<String, Object>> byUsername = loginJdbcTemplate.queryForList("""
                SELECT users_id, user_id, user_type
                FROM jippy_fm.users
                WHERE username = ?
                LIMIT 1
                """, username);

        if (!byUsername.isEmpty()) {
            Map<String, Object> login = byUsername.get(0);
            int userId = ((Number) login.get("user_id")).intValue();
            String userType = String.valueOf(login.get("user_type"));
            if (userId == customerId && "CUSTOMER".equalsIgnoreCase(userType)) {
                loginJdbcTemplate.update("""
                        UPDATE jippy_fm.users
                        SET password = COALESCE(?, password),
                            is_active = ?,
                            updated_at = ?
                        WHERE users_id = ?
                        """, password, String.valueOf(activeFlag), updatedAt,
                        ((Number) login.get("users_id")).longValue());
                return null;
            }
            return "Login username '" + username + "' already used by user_type="
                    + userType + " user_id=" + userId;
        }

        List<Map<String, Object>> byCustomer = loginJdbcTemplate.queryForList("""
                SELECT users_id, username, user_type
                FROM jippy_fm.users
                WHERE user_id = ? AND upper(user_type) = 'CUSTOMER'
                LIMIT 1
                """, customerId);

        if (!byCustomer.isEmpty()) {
            Map<String, Object> login = byCustomer.get(0);
            loginJdbcTemplate.update("""
                    UPDATE jippy_fm.users
                    SET username = ?,
                        password = COALESCE(?, password),
                        is_active = ?,
                        updated_at = ?
                    WHERE users_id = ?
                    """, username, password, String.valueOf(activeFlag), updatedAt,
                    ((Number) login.get("users_id")).longValue());
            return null;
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

        Integer migrated = targetJdbcTemplate.queryForObject("""
                SELECT count(*)
                FROM jippy_customer_and_order.customer
                WHERE source_customer_id IS NOT NULL
                """, Integer.class);
        int success = migrated == null ? 0 : migrated;

        response.put("totalSourceCustomers", total);
        response.put("successCount", success);
        response.put("failedCount", 0);
        response.put("skippedCount", 0);
        response.put("conflictCount", 0);
        response.put("pendingCount", Math.max(total - success, 0));
        response.put("inProgressCount", 0);
        response.put("attemptedCount", success);
        response.put("note", "customer_migration_tracking removed; "
                + "counts are based on customer.source_customer_id");
        return response;
    }

    public Map<String, Object> failed(int limit) {
        int size = limit <= 0 ? DEFAULT_BATCH_SIZE : Math.min(limit, MAX_BATCH_SIZE);
        List<Map<String, Object>> records = new ArrayList<>();
        for (Map<String, Object> sourceRow : findUnmigratedSourceRows(size)) {
            Map<String, Object> record = new LinkedHashMap<>();
            record.put("sourceId", ((Number) sourceRow.get("id")).longValue());
            record.put("firebaseId", trimToNull(sourceRow.get("firebase_id")));
            record.put("status", "NOT_MIGRATED");
            record.put("note", "No tracking table; call /retry to migrate this customer");
            records.add(record);
        }
        return Map.of("count", records.size(), "records", records);
    }

    private List<Map<String, Object>> findUnmigratedSourceRows(int limit) {
        List<Map<String, Object>> sourceRows = sourceJdbcTemplate.queryForList("""
                SELECT id, firebase_id
                FROM users
                WHERE role = 'customer' AND firebase_id IS NOT NULL
                ORDER BY id
                """);

        Set<String> migrated = new HashSet<>(targetJdbcTemplate.queryForList("""
                SELECT source_customer_id
                FROM jippy_customer_and_order.customer
                WHERE source_customer_id IS NOT NULL
                """, String.class));

        List<Map<String, Object>> missing = new ArrayList<>();
        for (Map<String, Object> sourceRow : sourceRows) {
            String firebaseId = trimToNull(sourceRow.get("firebase_id"));
            if (firebaseId != null && !migrated.contains(firebaseId)) {
                missing.add(sourceRow);
                if (missing.size() >= limit) {
                    break;
                }
            }
        }
        return missing;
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

            if (buildingName == null && data.latitude == null
                    && areaId == null && cityId == null) {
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
        result.put("written", 0);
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

    /**
     * Keeps digits only and removes the Indian 91 country code when the number
     * has 12 digits. A 10-digit number that starts with 91 (for example
     * 9182042050) is a valid local number and is left untouched.
     */
    private String normalizePhone(String phone) {
        if (phone == null) {
            return null;
        }
        String digits = phone.replaceAll("\\D", "");
        while (digits.length() > 10 && digits.startsWith("0")) {
            digits = digits.substring(1);
        }
        if (digits.length() == 12 && digits.startsWith(PHONE_COUNTRY_CODE)) {
            digits = digits.substring(PHONE_COUNTRY_CODE.length());
        }
        return digits.isEmpty() ? null : digits;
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

    /**
     * Parses source timestamp values. users.createdAt and users._updated_at are
     * varchar columns that store ISO-8601 UTC text such as
     * 2025-10-30T07:22:04.592Z, so plain JDBC returns them as Strings. The
     * UTC wall-clock part is kept as-is for the timestamp-without-time-zone
     * destination column.
     */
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
        if (value instanceof OffsetDateTime odt) {
            return Timestamp.valueOf(odt.toLocalDateTime());
        }

        String text = value.toString().trim();
        if (text.isEmpty()) {
            return null;
        }

        // 2025-10-30T07:22:04.592Z or 2025-10-30T07:22:04+05:30
        try {
            return Timestamp.valueOf(OffsetDateTime
                    .parse(text, DateTimeFormatter.ISO_OFFSET_DATE_TIME)
                    .toLocalDateTime());
        } catch (DateTimeParseException ignored) {
            // Try the next supported format.
        }

        // 2025-10-30T07:22:04.592
        try {
            return Timestamp.valueOf(
                    LocalDateTime.parse(text, DateTimeFormatter.ISO_LOCAL_DATE_TIME));
        } catch (DateTimeParseException ignored) {
            // Try the next supported format.
        }

        // 2025-10-30 07:22:04.592
        try {
            return Timestamp.valueOf(text);
        } catch (IllegalArgumentException ex) {
            log.warn("Could not parse timestamp value '{}'; using fallback", text);
            return null;
        }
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
