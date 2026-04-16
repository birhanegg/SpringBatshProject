package com.example.partition.exception;

/**
 * Indicates a person record failed validation during processing.
 */
public class InvalidPersonException extends RuntimeException {

    public InvalidPersonException(String message) {
        super(message);
    }
}
