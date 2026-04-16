package com.example.partition.processor;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;

import com.example.partition.exception.InvalidPersonException;
import com.example.partition.model.PartitionRow;
import com.example.partition.model.Person;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;

/**
 * Validates and normalizes input person data before writing export rows.
 */
@Component
public class PersonItemProcessor implements ItemProcessor<Person, PartitionRow> {

    // Business rule used to reject overly long names.
    private static final int MAX_NAME_LENGTH = 20;

    @Override
    public PartitionRow process(@NonNull Person item) {
        // Normalize and validate fields before writing to CSV.
        String name = normalizeName(item);
        String dob = normalizeDob(item);
        return new PartitionRow(item.id(), name, dob);
    }

    private String normalizeName(Person item) {
        String name = item.name() == null ? "" : item.name().trim();
        if (name.isBlank()) {
            throw new InvalidPersonException("Person id %s has a blank name".formatted(item.id()));
        }
        if (name.length() > MAX_NAME_LENGTH) {
            throw new InvalidPersonException("Person id %s exceeds max name length".formatted(item.id()));
        }
        return name;
    }

    private String normalizeDob(Person item) {
        String dob = item.dob() == null ? "" : item.dob().trim();
        try {
            // Parse and reformat to ISO-8601 yyyy-MM-dd.
            return LocalDate.parse(dob).toString();
        } catch (DateTimeParseException exception) {
            throw new InvalidPersonException("Person id %s has invalid dob '%s'".formatted(item.id(), item.dob()));
        }
    }
}
