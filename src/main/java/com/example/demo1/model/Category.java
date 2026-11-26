package com.example.demo1.model;

import java.sql.Timestamp;

/**
 * Domain model for the vendor_categories -> jippy_fm.categories migration.
 *
 * sourceCategoryId stores the original MySQL UUID so we can later map it to the
 * auto-generated INTEGER category_id that PostgreSQL creates.
 *
 * createdBy / updatedBy default to "system".
 * createdAt / updatedAt are set to CURRENT_TIMESTAMP in the writer SQL
 * (the source table has no timestamps).
 */
public class Category {

    private Integer categoryId;          // not read from source; Postgres auto-generates
    private String sourceCategoryId;     // source: id (varchar UUID) - stored for later mapping
    private String categoryName;         // source: title
    private String categoryType;         // source: vType
    private String categoryImageUrl;     // source: photo
    private Timestamp createdAt;
    private Timestamp updatedAt;
    private Integer createdBy = 0;
    private Integer updatedBy = 0;


    public Integer getCategoryId() {
        return categoryId;
    }

    public void setCategoryId(Integer categoryId) {
        this.categoryId = categoryId;
    }

    public String getSourceCategoryId() {
        return sourceCategoryId;
    }

    public void setSourceCategoryId(String sourceCategoryId) {
        this.sourceCategoryId = sourceCategoryId;
    }

    public String getCategoryName() {
        return categoryName;
    }

    public void setCategoryName(String categoryName) {
        this.categoryName = categoryName;
    }

    public String getCategoryType() {
        return categoryType;
    }

    public void setCategoryType(String categoryType) {
        this.categoryType = categoryType;
    }

    public String getCategoryImageUrl() {
        return categoryImageUrl;
    }

    public void setCategoryImageUrl(String categoryImageUrl) {
        this.categoryImageUrl = categoryImageUrl;
    }

    public Timestamp getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(Timestamp createdAt) {
        this.createdAt = createdAt;
    }

    public Integer getCreatedBy() {
        return createdBy;
    }

    public void setCreatedBy(Integer createdBy) {
        this.createdBy = createdBy;
    }

    public Timestamp getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Timestamp updatedAt) {
        this.updatedAt = updatedAt;
    }

    public Integer getUpdatedBy() {
        return updatedBy;
    }

    public void setUpdatedBy(Integer updatedBy) {
        this.updatedBy = updatedBy;
    }
}
