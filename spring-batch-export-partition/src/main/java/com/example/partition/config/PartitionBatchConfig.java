package com.example.partition.config;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import javax.sql.DataSource;

import com.example.partition.exception.InvalidPersonException;
import com.example.partition.listener.BatchSkipListener;
import com.example.partition.model.PartitionRow;
import com.example.partition.model.Person;
import com.example.partition.partitioner.IdRangePartitioner;
import com.example.partition.processor.PersonItemProcessor;
import com.example.partition.tasklet.MergePartitionFilesTasklet;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.configuration.annotation.StepScope;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.partition.support.Partitioner;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.PartitionStepBuilder;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.database.JdbcPagingItemReader;
import org.springframework.batch.item.database.Order;
import org.springframework.batch.item.database.builder.JdbcPagingItemReaderBuilder;
import org.springframework.batch.item.database.support.MySqlPagingQueryProvider;
import org.springframework.batch.item.file.FlatFileItemWriter;
import org.springframework.batch.item.file.builder.FlatFileItemWriterBuilder;
import org.springframework.batch.item.file.transform.BeanWrapperFieldExtractor;
import org.springframework.batch.item.file.transform.DelimitedLineAggregator;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.FileSystemResource;
import org.springframework.core.task.TaskExecutor;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.transaction.PlatformTransactionManager;

/**
 * Declares the Spring Batch job and step beans for partitioned person export.
 */
@Configuration
public class PartitionBatchConfig {

    // Splits the full person id range into smaller chunks for parallel workers.
    @Bean
    public Partitioner idRangePartitioner(JdbcTemplate jdbcTemplate) {
        return new IdRangePartitioner(jdbcTemplate);
    }

    @Bean
    @StepScope
    public JdbcPagingItemReader<Person> personPartitionReader(
            DataSource dataSource,
            @Value("#{stepExecutionContext['minId']}") Long minId,
            @Value("#{stepExecutionContext['maxId']}") Long maxId,
            @Value("${app.batch.page-size:500}") int pageSize
    ) {
        // Each worker only reads rows in its assigned id range.
        MySqlPagingQueryProvider queryProvider = new MySqlPagingQueryProvider();
        queryProvider.setSelectClause("SELECT id, name, dob");
        queryProvider.setFromClause("FROM person");
        queryProvider.setWhereClause("WHERE id BETWEEN :minId AND :maxId");
        queryProvider.setSortKeys(Map.of("id", Order.ASCENDING));

        RowMapper<Person> rowMapper = (rs, rowNum) -> new Person(
                rs.getLong("id"),
                rs.getString("name"),
                rs.getString("dob")
        );

        return new JdbcPagingItemReaderBuilder<Person>()
                .name("personPartitionReader")
                .dataSource(dataSource)
                .queryProvider(queryProvider)
                .parameterValues(Map.of("minId", minId, "maxId", maxId))
                .rowMapper(rowMapper)
                .pageSize(pageSize)
                .saveState(false)
                .build();
    }

    @Bean
    @StepScope
    public FlatFileItemWriter<PartitionRow> partitionFileWriter(
            @Value("#{stepExecutionContext['partitionName']}") String partitionName,
            @Value("${app.export.temp-dir}") String tempDir
    ) throws IOException {
        // Every partition writes to its own temporary CSV file.
        Path dir = Path.of(tempDir);
        Files.createDirectories(dir);
        String filePath = dir.resolve(partitionName + ".csv").toString();

        BeanWrapperFieldExtractor<PartitionRow> fieldExtractor = new BeanWrapperFieldExtractor<>();
        fieldExtractor.setNames(new String[]{"sourceId", "name", "dob"});
        fieldExtractor.afterPropertiesSet();

        DelimitedLineAggregator<PartitionRow> lineAggregator = new DelimitedLineAggregator<>();
        lineAggregator.setDelimiter(",");
        lineAggregator.setFieldExtractor(fieldExtractor);

        return new FlatFileItemWriterBuilder<PartitionRow>()
                .name("partitionFileWriter")
                .resource(new FileSystemResource(filePath))
                .lineAggregator(lineAggregator)
                .shouldDeleteIfExists(true)
                .build();
    }

    // Thread pool used by the partition step to run workers concurrently.
    @Bean
    public TaskExecutor partitionTaskExecutor(@Value("${app.batch.grid-size:4}") int gridSize) {
        ThreadPoolTaskExecutor taskExecutor = new ThreadPoolTaskExecutor();
        taskExecutor.setCorePoolSize(gridSize);
        taskExecutor.setMaxPoolSize(gridSize);
        taskExecutor.setThreadNamePrefix("partition-worker-");
        taskExecutor.initialize();
        return taskExecutor;
    }

    @Bean
    public Step workerStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            JdbcPagingItemReader<Person> personPartitionReader,
            PersonItemProcessor personItemProcessor,
            FlatFileItemWriter<PartitionRow> partitionFileWriter,
            BatchSkipListener batchSkipListener,
            @Value("${app.batch.chunk-size:500}") int chunkSize
    ) {
        // Worker flow: read one partition slice, validate/transform, then write to part file.
        return new StepBuilder("workerStep", jobRepository)
                .<Person, PartitionRow>chunk(chunkSize, transactionManager)
                .reader(personPartitionReader)
                .processor(personItemProcessor)
                .writer(partitionFileWriter)
                .faultTolerant()
                .skip(InvalidPersonException.class)
                .skipLimit(Integer.MAX_VALUE)
                .listener(batchSkipListener)
                .build();
    }

    @Bean
    public Step partitionStep(
            JobRepository jobRepository,
            Step workerStep,
            Partitioner idRangePartitioner,
            TaskExecutor partitionTaskExecutor,
            @Value("${app.batch.grid-size:4}") int gridSize
    ) {
        // Master step that launches multiple workerStep executions in parallel.
        return new PartitionStepBuilder(new StepBuilder("partitionStep", jobRepository))
                .partitioner("workerStep", idRangePartitioner)
                .step(workerStep)
                .gridSize(gridSize)
                .taskExecutor(partitionTaskExecutor)
                .build();
    }

    @Bean
    public Step mergeStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            @Value("${app.export.temp-dir}") String tempDir,
            @Value("${app.export.path}") String exportPath
    ) {
        // Runs after all partitions finish; merges part files into a final export file.
        return new StepBuilder("mergeStep", jobRepository)
                .tasklet(new MergePartitionFilesTasklet(tempDir, exportPath), transactionManager)
                .build();
    }

    @Bean
    public Job exportPersonsPartitionedJob(
            JobRepository jobRepository,
            Step partitionStep,
            Step mergeStep
    ) {
        // Job order is important: parallel export first, then single merge step.
        return new JobBuilder("exportPersonsPartitionedJob", jobRepository)
                .start(partitionStep)
                .next(mergeStep)
                .build();
    }
}
