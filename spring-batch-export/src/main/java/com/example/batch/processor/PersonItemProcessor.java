package com.example.batch.processor;

import java.time.LocalDate;
import java.time.format.DateTimeParseException;

import com.example.batch.exception.InvalidPersonException;
import com.example.batch.model.Person;
import com.example.batch.model.StagedPerson;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.lang.NonNull;
import org.springframework.stereotype.Component;

@Component
public class PersonItemProcessor implements ItemProcessor<Person, StagedPerson> {

    private static final int MAX_NAME_LENGTH = 20;

    @Override
    public StagedPerson process(@NonNull Person item) {
        String name = normalizeName(item);
        String dob = normalizeDob(item);

        return new StagedPerson(item.id(), name, dob);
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
            return LocalDate.parse(dob).toString();
        } catch (DateTimeParseException exception) {
            throw new InvalidPersonException(
                    "Person id %s has invalid dob '%s'".formatted(item.id(), item.dob()));
        }
    }
}
