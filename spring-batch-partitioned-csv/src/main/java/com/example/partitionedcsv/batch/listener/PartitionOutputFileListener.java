package com.example.partitionedcsv.batch.listener;

import org.springframework.batch.core.ExitStatus;
import org.springframework.batch.core.StepExecution;
import org.springframework.batch.core.StepExecutionListener;
import org.springframework.batch.core.annotation.BeforeStep;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.file.Path;

@Component
public class PartitionOutputFileListener implements StepExecutionListener {

    private final String outputDir;
    private final String tempPrefix;

    public PartitionOutputFileListener(@Value("${app.batch.output-dir}") String outputDir,
                                       @Value("${app.batch.temp-file-prefix}") String tempPrefix) {
        this.outputDir = outputDir;
        this.tempPrefix = tempPrefix;
    }

    @BeforeStep
    public void beforeStep(StepExecution stepExecution) {
        // Each partition writes to a dedicated temporary CSV to avoid file write contention.
        String partitionName = stepExecution.getExecutionContext().getString("partitionName");
        String fileName = tempPrefix + partitionName + ".csv";
        Path outputFile = Path.of(outputDir, fileName);
        stepExecution.getExecutionContext().putString("partitionOutputFile", outputFile.toString());
    }

    @Override
    public ExitStatus afterStep(StepExecution stepExecution) {
        return stepExecution.getExitStatus();
    }
}
