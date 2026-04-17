package com.example.partitionedcsv.config;

import com.example.partitionedcsv.batch.listener.PartitionOutputFileListener;
import com.example.partitionedcsv.batch.partitioner.LineRangePartitioner;
import com.example.partitionedcsv.batch.processor.PersonProcessor;
import com.example.partitionedcsv.batch.reader.PartitionedCsvItemReader;
import com.example.partitionedcsv.batch.tasklet.MergeOutputTasklet;
import com.example.partitionedcsv.batch.writer.PersonOutputFieldExtractor;
import com.example.partitionedcsv.model.PersonInput;
import com.example.partitionedcsv.model.PersonOutput;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.configuration.annotation.EnableBatchProcessing;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.partition.support.Partitioner;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.file.FlatFileItemWriter;
import org.springframework.batch.item.file.builder.FlatFileItemWriterBuilder;
import org.springframework.batch.item.file.transform.DelimitedLineAggregator;
import org.springframework.batch.repeat.policy.SimpleCompletionPolicy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.task.TaskExecutor;
import org.springframework.scheduling.concurrent.CustomizableThreadFactory;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.transaction.PlatformTransactionManager;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

@Configuration
@EnableBatchProcessing
public class BatchConfig {

    @Bean
    public Job partitionedCsvJob(JobRepository jobRepository,
                                 Step masterStep,
                                 Step mergeStep) {
        // 1) Process input in partitions, 2) merge partition outputs into one final file.
        return new JobBuilder("partitionedCsvJob", jobRepository)
                .start(masterStep)
                .next(mergeStep)
                .build();
    }

    @Bean
    public Step masterStep(JobRepository jobRepository,
                           PlatformTransactionManager transactionManager,
                           Step workerStep,
                           Partitioner partitioner,
                           TaskExecutor partitionTaskExecutor,
                           @Value("${app.batch.grid-size}") int gridSize) {
        // Master step creates partition execution contexts and dispatches workerStep in parallel.
        return new StepBuilder("masterStep", jobRepository)
                .partitioner("workerStep", partitioner)
                .step(workerStep)
                .gridSize(gridSize)
                .taskExecutor(partitionTaskExecutor)
                .build();
    }

    @Bean
    public Step workerStep(JobRepository jobRepository,
                           PlatformTransactionManager transactionManager,
                           PartitionedCsvItemReader reader,
                           PersonProcessor processor,
                           FlatFileItemWriter<PersonOutput> partitionWriter,
                           PartitionOutputFileListener partitionOutputFileListener,
                           @Value("${app.batch.chunk-size}") int chunkSize) {
        // Worker reads a range of lines, transforms records, then writes only to its own temp file.
        return new StepBuilder("workerStep", jobRepository)
                .<PersonInput, PersonOutput>chunk(new SimpleCompletionPolicy(chunkSize), transactionManager)
                .reader(reader)
                .processor(processor)
                .writer(partitionWriter)
                .listener(partitionOutputFileListener)
                .build();
    }

    @Bean
    @StepScope
    public PartitionedCsvItemReader partitionedCsvItemReader(
            @Value("#{stepExecutionContext['start']}") long start,
            @Value("#{stepExecutionContext['end']}") long end,
            @Value("${app.batch.input-file}") String inputFile) {
        // Reader bean is step-scoped so each partition gets its own start/end boundaries.
        return new PartitionedCsvItemReader(start, end, inputFile);
    }

    @Bean
    public Step mergeStep(JobRepository jobRepository,
                          PlatformTransactionManager transactionManager,
                          MergeOutputTasklet mergeOutputTasklet) {
        return new StepBuilder("mergeStep", jobRepository)
                .tasklet(mergeOutputTasklet, transactionManager)
                .build();
    }

    @Bean
    public Partitioner partitioner(@Value("${app.batch.input-file}") String inputFile) throws IOException {
        // Total line count is used to split work evenly among the configured grid size.
        long totalLines = Files.lines(Path.of(inputFile)).count();
        return new LineRangePartitioner(totalLines);
    }

    @Bean
    public TaskExecutor partitionTaskExecutor(@Value("${app.batch.thread-pool-size}") int poolSize) {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setThreadNamePrefix("batch-worker-");
        executor.setCorePoolSize(poolSize);
        executor.setMaxPoolSize(poolSize);
        executor.setQueueCapacity(poolSize * 2);
        CustomizableThreadFactory threadFactory = new CustomizableThreadFactory("batch-worker-");
        threadFactory.setDaemon(true);
        executor.setThreadFactory(threadFactory);
        executor.initialize();
        return executor;
    }

    @Bean
    @StepScope
    public FlatFileItemWriter<PersonOutput> partitionWriter(
            @Value("#{stepExecutionContext['partitionOutputFile']}") String outputFilePath,
            PersonOutputFieldExtractor personOutputFieldExtractor) {
        DelimitedLineAggregator<PersonOutput> aggregator = new DelimitedLineAggregator<>();
        aggregator.setDelimiter(",");
        aggregator.setFieldExtractor(personOutputFieldExtractor);

        return new FlatFileItemWriterBuilder<PersonOutput>()
                .name("partitionWriter")
                .resource(new FileSystemResource(outputFilePath))
                .lineAggregator(aggregator)
                .append(false)
                .shouldDeleteIfExists(true)
                .build();
    }
}
