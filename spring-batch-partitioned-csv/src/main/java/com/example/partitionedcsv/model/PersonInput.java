package com.example.partitionedcsv.model;

import java.time.LocalDate;

public record PersonInput(
        long rowNumber,
        String firstName,
        String lastName,
        LocalDate dob
) {
}
