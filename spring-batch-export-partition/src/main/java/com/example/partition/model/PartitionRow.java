package com.example.partition.model;

/**
 * Normalized row written by worker steps into partition CSV files.
 */
public record PartitionRow(Long sourceId, String name, String dob) {
}
