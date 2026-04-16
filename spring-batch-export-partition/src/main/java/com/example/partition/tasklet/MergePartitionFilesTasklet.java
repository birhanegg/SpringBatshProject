package com.example.partition.tasklet;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;

import org.springframework.batch.core.StepContribution;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.repeat.RepeatStatus;

/**
 * Merges all partition CSV files into a single final export file.
 */
public class MergePartitionFilesTasklet implements Tasklet {

    private final String tempDir;
    private final String exportPath;

    public MergePartitionFilesTasklet(String tempDir, String exportPath) {
        this.tempDir = tempDir;
        this.exportPath = exportPath;
    }

    @Override
    public RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext) throws Exception {
        Path partsPath = Path.of(tempDir);
        Path outputPath = Path.of(exportPath);

        if (outputPath.getParent() != null) {
            Files.createDirectories(outputPath.getParent());
        }
        Files.createDirectories(partsPath);

        List<Path> partFiles;
        try (var stream = Files.list(partsPath)) {
            // Pick only partition output files and keep deterministic order.
            partFiles = stream
                    .filter(path -> path.getFileName().toString().startsWith("part-"))
                    .sorted(Comparator.comparing(path -> path.getFileName().toString()))
                    .toList();
        }

        long sequence = 0L;
        try (BufferedWriter writer = Files.newBufferedWriter(outputPath)) {
            // Write the final header once; each valid input line becomes one export line.
            writer.write("sequenceNumber,name,dob");
            writer.newLine();

            for (Path partFile : partFiles) {
                List<String> lines = Files.readAllLines(partFile);
                for (String line : lines) {
                    if (line == null || line.isBlank()) {
                        continue;
                    }
                    // Partition rows are "sourceId,name,dob"; sourceId is replaced by sequence.
                    String[] values = line.split(",", -1);
                    if (values.length != 3) {
                        continue;
                    }
                    sequence++;
                    writer.write(sequence + "," + values[1] + "," + values[2]);
                    writer.newLine();
                }
            }
        }

        cleanupFiles(partFiles);
        return RepeatStatus.FINISHED;
    }

    private void cleanupFiles(List<Path> partFiles) {
        for (Path partFile : partFiles) {
            try {
                Files.deleteIfExists(partFile);
            } catch (IOException ignored) {
                // Ignore cleanup failure to avoid failing successful export.
            }
        }
    }
}
