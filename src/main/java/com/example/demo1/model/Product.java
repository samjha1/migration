package com.example.demo1.model;

import java.sql.Timestamp;

/**
 * Domain model for the master_products migration.
 *
 * sourceCategoryId holds the source UUID (categoryID) read from MySQL.
 * categoryId is the TARGET integer ID looked up from jippy_fm.categories
 * via the UUID->integer mapping built before product migration starts.
 *
 * createdBy / updatedBy default to "system" because they do NOT exist in the source.
 */
public class Product {

    private Long masterProductId;
    private String masterProductName;
    private String description;
    private String photo;
    private String sourceCategoryId;   // source: categoryID (varchar UUID)
    private String categoryName;       // source: categoryTitle
    private Boolean isVeg;             // source: veg (tinyint(1))
    private String cuisineType;        // source: cuisine_type
    private Boolean hasOptions;        // source: has_options (tinyint(1))
    private String options;            // source: options (longtext JSON)
    private Timestamp createdAt;
    private String createdBy = "system";
    private Timestamp updatedAt;
    private String updatedBy = "system";
    private Integer categoryId;        // target: jippy_fm.categories.category_id (auto-generated int)

    public Long getMasterProductId() {
        return masterProductId;
    }

    public void setMasterProductId(Long masterProductId) {
        this.masterProductId = masterProductId;
    }

    public String getMasterProductName() {
        return masterProductName;
    }

    public void setMasterProductName(String masterProductName) {
        this.masterProductName = masterProductName;
    }

    public String getDescription() {
        return description;
    }

    public void setDescription(String description) {
        this.description = description;
    }

    public String getPhoto() {
        return photo;
    }

    public void setPhoto(String photo) {
        this.photo = photo;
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

    public Boolean getIsVeg() {
        return isVeg;
    }

    public void setIsVeg(Boolean isVeg) {
        this.isVeg = isVeg;
    }

    public String getCuisineType() {
        return cuisineType;
    }

    public void setCuisineType(String cuisineType) {
        this.cuisineType = cuisineType;
    }

    public Boolean getHasOptions() {
        return hasOptions;
    }

    public void setHasOptions(Boolean hasOptions) {
        this.hasOptions = hasOptions;
    }

    public String getOptions() {
        return options;
    }

    public void setOptions(String options) {
        this.options = options;
    }

    public Timestamp getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(Timestamp createdAt) {
        this.createdAt = createdAt;
    }

    public String getCreatedBy() {
        return createdBy;
    }

    public void setCreatedBy(String createdBy) {
        this.createdBy = createdBy;
    }

    public Timestamp getUpdatedAt() {
        return updatedAt;
    }

    public void setUpdatedAt(Timestamp updatedAt) {
        this.updatedAt = updatedAt;
    }

    public String getUpdatedBy() {
        return updatedBy;
    }

    public void setUpdatedBy(String updatedBy) {
        this.updatedBy = updatedBy;
    }

    public Integer getCategoryId() {
        return categoryId;
    }

    public void setCategoryId(Integer categoryId) {
        this.categoryId = categoryId;
    }
}
