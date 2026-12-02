//package com.example.demo1.config;
//
//import javax.sql.DataSource;
//
//import org.springframework.beans.factory.annotation.Autowired;
//import org.springframework.boot.jdbc.DataSourceBuilder;
//import org.springframework.context.annotation.Bean;
//import org.springframework.context.annotation.Configuration;
//import org.springframework.context.annotation.Primary;
//import org.springframework.core.env.Environment;
//
///**
// * DataSource configuration for the master_products migration.
// *
// * - sourceDataSource     -> local MySQL (XAMPP)
// * - fmCloneDataSource    -> remote PostgreSQL (jippy_fm schema)
// *
// * fmCloneDataSource is marked @Primary so Spring Boot's Batch auto-configuration uses
// * PostgreSQL for its transaction manager and JobRepository metadata tables.
// *
// * NOTE: Properties are bound manually via Environment because DataSourceBuilder
// * does not automatically map spring.datasource.*.url to HikariDataSource.setJdbcUrl().
// */
//@Configuration
//public class DataSourceConfig {
//
//    @Autowired
//    private Environment env;
//
//    @Bean(name = "sourceDataSource")
//    public DataSource sourceDataSource() {
//        return DataSourceBuilder.create()
//                .url(env.getProperty("spring.datasource.source.url"))
//                .username(env.getProperty("spring.datasource.source.username"))
//                .password(env.getProperty("spring.datasource.source.password"))
//                .driverClassName(env.getProperty("spring.datasource.source.driver-class-name"))
//                .build();
//    }
//
//    @Bean(name = "fmCloneDataSource")
//    @Primary
//    public DataSource fmCloneDataSource() {
//        return DataSourceBuilder.create()
//                .url(env.getProperty("spring.datasource.fm-clone.url"))
//                .username(env.getProperty("spring.datasource.fm-clone.username"))
//                .password(env.getProperty("spring.datasource.fm-clone.password"))
//                .driverClassName(env.getProperty("spring.datasource.fm-clone.driver-class-name"))
//                .build();
//    }
//}



package com.example.demo1.config;

import javax.sql.DataSource;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.jdbc.DataSourceBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.core.env.Environment;

@Configuration
public class DataSourceConfig {

    @Autowired
    private Environment env;

    private String getRequired(String key) {
        String value = env.getProperty(key);

        if (value == null || value.isBlank()) {
            throw new IllegalStateException(
                    "Missing application property: " + key
            );
        }

        return value;
    }

    @Bean(name = "sourceDataSource")
    public DataSource sourceDataSource() {
        String url = getRequired("spring.datasource.source.url");

        System.out.println("SOURCE JDBC URL: " + url);

        return DataSourceBuilder.create()
                .type(com.zaxxer.hikari.HikariDataSource.class)
                .url(url)
                .username(getRequired("spring.datasource.source.username"))
                .password(getRequired("spring.datasource.source.password"))
                .driverClassName(getRequired("spring.datasource.source.driver-class-name"))
                .build();
    }

    @Bean(name = "fmCloneDataSource")
    @Primary
    public DataSource fmCloneDataSource() {
        String url = getRequired("spring.datasource.fm-clone.url");

        System.out.println("FM CLONE JDBC URL: " + url);

        return DataSourceBuilder.create()
                .type(com.zaxxer.hikari.HikariDataSource.class)
                .url(url)
                .username(getRequired("spring.datasource.fm-clone.username"))
                .password(getRequired("spring.datasource.fm-clone.password"))
                .driverClassName(getRequired("spring.datasource.fm-clone.driver-class-name"))
                .build();
    }

    /**
     * CO clone database (schema jippy_customer_and_order): customers, delivery
     * addresses and orders. Kept separate from fmCloneDataSource because the
     * customer migration writes to both databases.
     */
    @Bean(name = "coCloneDataSource")
    public DataSource coCloneDataSource() {
        String url = getRequired("spring.datasource.co-clone.url");

        System.out.println("CO CLONE JDBC URL: " + url);

        return DataSourceBuilder.create()
                .type(com.zaxxer.hikari.HikariDataSource.class)
                .url(url)
                .username(getRequired("spring.datasource.co-clone.username"))
                .password(getRequired("spring.datasource.co-clone.password"))
                .driverClassName(getRequired("spring.datasource.co-clone.driver-class-name"))
                .build();
    }
}
