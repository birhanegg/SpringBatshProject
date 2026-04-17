package com.example.partitionedcsv.batch.reader;

import com.example.partitionedcsv.exception.InvalidPersonException;
import com.example.partitionedcsv.model.PersonInput;
import org.springframework.batch.item.ExecutionContext;
import org.springframework.batch.item.ItemStreamException;
import org.springframework.batch.item.ItemStreamReader;
import org.springframework.batch.item.file.transform.DelimitedLineTokenizer;
import org.springframework.batch.item.file.transform.FieldSet;
import org.springframework.batch.item.file.transform.IncorrectTokenCountException;
import org.springframework.batch.item.file.transform.LineTokenizer;
import org.springframework.beans.factory.annotation.Value;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.List;

public class PartitionedCsvItemReader implements ItemStreamReader<PersonInput> {

    private final LineTokenizer tokenizer;
    private final String inputFile;
    private List<String> lines;
    private long startIndex;
    private long endIndex;
    private long current;

    public PartitionedCsvItemReader(@Value("#{stepExecutionContext['start']}") long start,
                                    @Value("#{stepExecutionContext['end']}") long end,
                                    @Value("${app.batch.input-file}") String inputFile) {
        this.startIndex = start;
        this.endIndex = end;
        this.inputFile = inputFile;
        DelimitedLineTokenizer delimitedLineTokenizer = new DelimitedLineTokenizer();
        delimitedLineTokenizer.setNames("firstName", "lastName", "dob");
        delimitedLineTokenizer.setDelimiter(",");
        delimitedLineTokenizer.setStrict(true);
        this.tokenizer = delimitedLineTokenizer;
    }

    @Override
    public PersonInput read() {
        if (current > endIndex) {
            return null;
        }

        String line = lines.get((int) current);
        long rowNumber = current + 1;
        current++;
        return parse(rowNumber, line);
    }

    @Override
    public void open(ExecutionContext executionContext) throws ItemStreamException {
        try {
            // This reader handles only one partition, but keeps restartability by storing current index.
            this.lines = Files.readAllLines(Path.of(inputFile));
            this.current = executionContext.containsKey("current") ? executionContext.getLong("current") : startIndex;
        } catch (IOException ex) {
            throw new ItemStreamException("Cannot read input file: " + inputFile, ex);
        }
    }

    @Override
    public void update(ExecutionContext executionContext) throws ItemStreamException {
        executionContext.putLong("current", current);
    }

    @Override
    public void close() {
        this.lines = null;
    }

    private PersonInput parse(long rowNumber, String line) {
        try {
            FieldSet fieldSet = tokenizer.tokenize(line);
            String firstName = fieldSet.readString("firstName");
            String lastName = fieldSet.readString("lastName");
            String dobText = fieldSet.readString("dob");

            validateLength("First Name", firstName, 16, rowNumber);
            validateLength("Last Name", lastName, 21, rowNumber);
            validateLength("DOB", dobText, 10, rowNumber);

            LocalDate dob;
            try {
                dob = LocalDate.parse(dobText);
            } catch (DateTimeParseException ex) {
                throw new InvalidPersonException("Invalid DOB format at row " + rowNumber + ": " + dobText);
            }
            return new PersonInput(rowNumber, firstName, lastName, dob);
        } catch (IncorrectTokenCountException ex) {
            throw new InvalidPersonException("Invalid csv format at row " + rowNumber + ": " + line);
        }
    }

    private void validateLength(String fieldName, String value, int expectedLength, long rowNumber) {
        if (value == null || value.length() != expectedLength) {
            throw new InvalidPersonException(
                    fieldName + " must be exactly " + expectedLength + " chars at row " + rowNumber
            );
        }
    }
}
