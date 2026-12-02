# demo1

Spring Batch migration service: MySQL (`livesam`) -> PostgreSQL (`jippy_fm`).

## 1. Migrate categories + images (batch-wise, single API)

```bash
curl -X POST "http://localhost:8080/api/batch/categories?lastId=0&batchSize=5"
```

Each call processes up to `batchSize` categories:

- upserts `vendor_categories` into `jippy_fm.categories`
- always sets `category_type = 'ALL'`
- downloads `vendor_categories.photo`, uploads it to S3 and updates
  `jippy_fm.categories.category_image_url`

`lastId` is the offset returned by the previous call (`0` for the first call).
Keep calling with the returned `lastId` until `hasMore` is `false`.

Example response:

```json
{
  "lastId": 5,
  "processed": 5,
  "imagesProcessed": 5,
  "imagesSkipped": 0,
  "imagesFailed": 0,
  "failed": 0,
  "hasMore": true,
  "batchSize": 5,
  "errors": [],
  "message": "Category + image batch migrated. Call again with lastId=5"
}
```

When the last batch finishes, the response message is
`Categories + images migration completed and mapping loaded`. Every call also
normalizes all rows in `jippy_fm.categories` to `category_type = 'ALL'`.

## 2. Image-only API (optional)

```bash
curl -X POST "http://localhost:8080/api/batch/category-images?lastId=0&batchSize=5"
```

Kept for retrying images independently. Reads `vendor_categories.photo` directly
from MySQL, uploads to S3 and updates `category_image_url`.

## 3. Migrate products + photos (batch-wise)

```bash
curl -X POST "http://localhost:8080/api/batch/products?lastId=0&batchSize=5"
```

Each call processes up to `batchSize` products (`master_products.id > lastId`):

- resolves the source category UUID to `jippy_fm.categories.category_id`
- upserts into `jippy_fm.master_products`
- writes `has_options = 0` always
- writes `options = NULL` always
- writes `product_type = 'p'` always
- downloads `master_products.photo`, uploads it to S3 under
  `products/{productId}/images/...` and updates `photo`

Keep calling with the returned `lastId` until `hasMore` is `false`.

Example response:

```json
{
  "lastId": 8,
  "processed": 1,
  "imagesProcessed": 1,
  "imagesSkipped": 0,
  "imagesFailed": 0,
  "failed": 0,
  "hasMore": true,
  "batchSize": 1,
  "errors": [],
  "message": "Product batch migrated. Call again with lastId=8"
}
```

## 4. Full migration (categories + products, no images)

```bash
curl -X POST http://localhost:8080/api/batch/migrate-all
```

## 5. Customer migration (MySQL users -> PostgreSQL)

Migrates only `users.role = 'customer'` into:

- `jippy_customer_and_order.customer` (preserves `users.firebase_id` in `source_customer_id`)
- `jippy_customer_and_order.customer_delivery_addresses` (parses `shippingAddress` JSON, PostGIS POINT)
- `jippy_fm.users` (`user_id = customer.customer_id`, `user_type = 'CUSTOMER'`)

Tracking is stored in `jippy_customer_and_order.customer_migration_tracking`.
Passwords are copied as-is (BCrypt `$2y$` hashes are never re-hashed).
Re-running is idempotent (matches on `source_customer_id`).

```bash
# Migrate one batch; call again with the returned lastId until hasMore=false
curl -X POST http://localhost:8080/api/migration/customers ^
  -H "Content-Type: application/json" ^
  -d "{\"batchSize\":100,\"dryRun\":false,\"retryFailed\":false,\"lastId\":0}"

# Migrate a single customer by MySQL users.id
curl -X POST http://localhost:8080/api/migration/customers/44125

# Status / failed records / retry
curl http://localhost:8080/api/migration/customers/status
curl http://localhost:8080/api/migration/customers/failed
curl -X POST http://localhost:8080/api/migration/customers/retry ^
  -H "Content-Type: application/json" -d "{\"batchSize\":100}"
```
