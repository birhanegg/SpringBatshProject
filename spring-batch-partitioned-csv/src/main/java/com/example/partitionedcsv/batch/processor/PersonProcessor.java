package com.example.partitionedcsv.batch.processor;

import com.example.partitionedcsv.model.PersonInput;
import com.example.partitionedcsv.model.PersonOutput;
import org.springframework.batch.item.ItemProcessor;
import org.springframework.stereotype.Component;

import java.time.LocalDate;

@Component
public class PersonProcessor implements ItemProcessor<PersonInput, PersonOutput> {

    @Override
    public PersonOutput process(PersonInput item) {
        // Sequence number is left-padded to fixed 10 digits as required by output spec.
        String sequenceNumber = String.format("%010d", item.rowNumber());
        String firstName = fixedLength(item.firstName(), 16);
        String lastName = fixedLength(item.lastName(), 21);
        String dob = item.dob().toString();

        return new PersonOutput(
                sequenceNumber,
                firstName,
                lastName,
                dob,
                LocalDate.now()
        );
    }

    private String fixedLength(String value, int length) {
        if (value.length() >= length) {
            return value.substring(0, length);
        }
        return String.format("%1$-" + length + "s", value);
    }
}
