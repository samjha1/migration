package com.example.demo1.processor;

import com.example.demo1.model.Product;
import com.example.demo1.service.CategoryMappingService;
import org.springframework.batch.infrastructure.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.util.Map;

/**
 * ItemProcessor for product migration.
 *
 * Looks up the source category UUID (categoryID) in the UUID->integer mapping
 * built from jippy_fm.categories, and sets the target integer categoryId on
 * the Product before it is written to PostgreSQL.
 */
@Component
public class ProductCategoryProcessor implements ItemProcessor<Product, Product> {

    private final CategoryMappingService categoryMappingService;

    public ProductCategoryProcessor(CategoryMappingService categoryMappingService) {
        this.categoryMappingService = categoryMappingService;
    }

    @Override
    public Product process(Product product) throws Exception {
        Map<String, Integer> mapping = categoryMappingService.getMapping();
        Integer targetCategoryId = mapping.get(product.getSourceCategoryId());

        if (targetCategoryId == null) {
            throw new IllegalStateException(
                    "No category mapping found for source category UUID: " + product.getSourceCategoryId() +
                    ". Make sure categories were migrated first."
            );
        }

        product.setCategoryId(targetCategoryId);
        return product;
    }
}
