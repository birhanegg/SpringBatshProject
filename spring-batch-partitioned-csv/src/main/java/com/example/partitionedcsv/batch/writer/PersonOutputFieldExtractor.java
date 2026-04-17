package com.example.partitionedcsv.batch.writer;

import com.example.partitionedcsv.model.PersonOutput;
import org.springframework.batch.item.file.transform.FieldExtractor;
import org.springframework.stereotype.Component;

@Component
public class PersonOutputFieldExtractor implements FieldExtractor<PersonOutput> {

    @Override
    public Object[] extract(PersonOutput item) {
        // Order here defines how fields appear in each output CSV row.
        return new Object[]{
                item.sequenceNumber(),
                item.firstName(),
                item.lastName(),
                item.dob(),
                item.processDate().toString()
        };
    }
}
