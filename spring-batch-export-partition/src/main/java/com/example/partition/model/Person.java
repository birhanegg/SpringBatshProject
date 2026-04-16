package com.example.partition.model;

/**
 * Raw person row read from the source table.
 */
public record Person(Long id, String name, String dob) {
}
