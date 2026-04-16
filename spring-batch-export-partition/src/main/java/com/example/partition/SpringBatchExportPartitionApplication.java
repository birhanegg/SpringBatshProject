package com.example.partition;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Spring Boot entry point for the partitioned export batch application.
 */
@SpringBootApplication
public class SpringBatchExportPartitionApplication {

    public static void main(String[] args) {
        SpringApplication.run(SpringBatchExportPartitionApplication.class, args);
    }
}
