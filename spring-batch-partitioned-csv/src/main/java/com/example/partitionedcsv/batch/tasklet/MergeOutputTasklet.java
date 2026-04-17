package com.example.partitionedcsv.batch.tasklet;

import org.springframework.batch.core.StepContribution;
import org.springframework.batch.core.scope.context.ChunkContext;
import org.springframework.batch.core.step.tasklet.Tasklet;
import org.springframework.batch.repeat.RepeatStatus;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

@Component
public class MergeOutputTasklet implements Tasklet {

    private final String outputDir;
    private final String finalOutputFile;
    private final String tempPrefix;

    public MergeOutputTasklet(@Value("${app.batch.output-dir}") String outputDir,
                              @Value("${app.batch.final-output-file}") String finalOutputFile,
                              @Value("${app.batch.temp-file-prefix}") String tempPrefix) {
        this.outputDir = outputDir;
        this.finalOutputFile = finalOutputFile;
        this.tempPrefix = tempPrefix;
    }

    @Override
    public RepeatStatus execute(StepContribution contribution, ChunkContext chunkContext) throws Exception {
        Path outputDirectory = Path.of(outputDir);
        Files.createDirectories(outputDirectory);

        List<Path> partFiles = Files.list(outputDirectory)
                .filter(path -> path.getFileName().toString().startsWith(tempPrefix))
                .sorted(Comparator.comparing(Path::toString))
                .collect(Collectors.toList());

        Path outputFile = outputDirectory.resolve(finalOutputFile);
        Files.deleteIfExists(outputFile);
        Files.createFile(outputFile);

        // Merge all partition files into one final output, preserving sorted file order.
        for (Path partFile : partFiles) {
            List<String> lines = Files.readAllLines(partFile);
            Files.write(outputFile, lines, java.nio.file.StandardOpenOption.APPEND);
        }

        deletePartFiles(partFiles);
        return RepeatStatus.FINISHED;
    }

    private void deletePartFiles(List<Path> partFiles) {
        for (Path partFile : partFiles) {
            try {
                Files.deleteIfExists(partFile);
            } catch (IOException ignored) {
                // Keep final result available even if cleanup is partial.
            }
        }
    }
}
