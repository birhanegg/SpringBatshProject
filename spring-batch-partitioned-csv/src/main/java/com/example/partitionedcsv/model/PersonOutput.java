package com.example.partitionedcsv.model;

import java.time.LocalDate;

public record PersonOutput(
        String sequenceNumber,
        String firstName,
        String lastName,
        String dob,
        LocalDate processDate
) {
}
