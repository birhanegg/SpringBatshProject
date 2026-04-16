package com.example.batch.config;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import javax.sql.DataSource;

import com.example.batch.exception.InvalidPersonException;
import com.example.batch.listener.BatchJobListener;
import com.example.batch.listener.BatchSkipListener;
import com.example.batch.model.Person;
import com.example.batch.model.PersonCsv;
import com.example.batch.model.StagedPerson;
import com.example.batch.processor.PersonItemProcessor;
import org.springframework.batch.core.Job;
import org.springframework.batch.core.Step;
import org.springframework.batch.core.job.builder.JobBuilder;
import org.springframework.batch.core.repository.JobRepository;
import org.springframework.batch.core.step.builder.StepBuilder;
import org.springframework.batch.item.database.JdbcBatchItemWriter;
import org.springframework.batch.item.database.JdbcCursorItemReader;
import org.springframework.batch.item.database.JdbcPagingItemReader;
import org.springframework.batch.item.database.Order;
import org.springframework.batch.item.database.builder.JdbcBatchItemWriterBuilder;
import org.springframework.batch.item.database.builder.JdbcCursorItemReaderBuilder;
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
import org.springframework.jdbc.core.RowMapper;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;
import org.springframework.transaction.PlatformTransactionManager;

@Configuration
public class BatchConfig {

    @Bean
    public JdbcPagingItemReader<Person> personReader(
            DataSource dataSource,
            @Value("${app.batch.page-size:500}") int pageSize
    ) {
        MySqlPagingQueryProvider queryProvider = new MySqlPagingQueryProvider();
        queryProvider.setSelectClause("SELECT id, name, dob");
        queryProvider.setFromClause("FROM person");
        queryProvider.setSortKeys(Map.of("id", Order.ASCENDING));

        RowMapper<Person> rowMapper = (rs, rowNum) -> new Person(
                rs.getLong("id"),
                rs.getString("name"),
                rs.getString("dob")
        );

        return new JdbcPagingItemReaderBuilder<Person>()
                .name("personReader")
                .dataSource(dataSource)
                .queryProvider(queryProvider)
                .rowMapper(rowMapper)
                .pageSize(pageSize)
                .saveState(false)
                .build();
    }

    @Bean
    public JdbcBatchItemWriter<StagedPerson> personStageWriter(DataSource dataSource) {
        return new JdbcBatchItemWriterBuilder<StagedPerson>()
                .dataSource(dataSource)
                .sql("INSERT INTO person_export_stage (source_id, name, dob) VALUES (:sourceId, :name, :dob)")
                .beanMapped()
                .build();
    }

    @Bean
    public JdbcCursorItemReader<PersonCsv> orderedStageReader(DataSource dataSource) {
        return new JdbcCursorItemReaderBuilder<PersonCsv>()
                .name("orderedStageReader")
                .dataSource(dataSource)
                .sql("""
                        SELECT ROW_NUMBER() OVER (ORDER BY source_id) AS sequence_number,
                               name,
                               dob
                        FROM person_export_stage
                        ORDER BY source_id
                        """)
                .rowMapper((rs, rowNum) -> new PersonCsv(
                        rs.getLong("sequence_number"),
                        rs.getString("name"),
                        rs.getString("dob")
                ))
                .build();
    }

    @Bean
    public FlatFileItemWriter<PersonCsv> personFileWriter(@Value("${app.export.path}") String exportPath)
            throws IOException {
        Path path = Path.of(exportPath);
        if (path.getParent() != null) {
            Files.createDirectories(path.getParent());
        }

        BeanWrapperFieldExtractor<PersonCsv> fieldExtractor = new BeanWrapperFieldExtractor<>();
        fieldExtractor.setNames(new String[]{"sequenceNumber", "name", "dob"});
        fieldExtractor.afterPropertiesSet();

        DelimitedLineAggregator<PersonCsv> lineAggregator = new DelimitedLineAggregator<>();
        lineAggregator.setDelimiter(",");
        lineAggregator.setFieldExtractor(fieldExtractor);

        return new FlatFileItemWriterBuilder<PersonCsv>()
                .name("personFileWriter")
                .resource(new FileSystemResource(exportPath))
                .lineAggregator(lineAggregator)
                .shouldDeleteIfExists(true)
                .transactional(true)
                .headerCallback(writer -> writer.write("sequenceNumber,name,dob"))
                .build();
    }

    @Bean
    public TaskExecutor batchTaskExecutor(
            @Value("${app.batch.core-pool-size:4}") int corePoolSize,
            @Value("${app.batch.max-pool-size:8}") int maxPoolSize,
            @Value("${app.batch.queue-capacity:32}") int queueCapacity
    ) {
        ThreadPoolTaskExecutor taskExecutor = new ThreadPoolTaskExecutor();
        taskExecutor.setThreadNamePrefix("person-export-");
        taskExecutor.setCorePoolSize(corePoolSize);
        taskExecutor.setMaxPoolSize(maxPoolSize);
        taskExecutor.setQueueCapacity(queueCapacity);
        taskExecutor.setWaitForTasksToCompleteOnShutdown(true);
        taskExecutor.setAwaitTerminationSeconds(30);
        taskExecutor.initialize();
        return taskExecutor;
    }

    @Bean
    public Step stagePersonsStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            JdbcPagingItemReader<Person> personReader,
            PersonItemProcessor personItemProcessor,
            JdbcBatchItemWriter<StagedPerson> personStageWriter,
            TaskExecutor batchTaskExecutor,
            BatchSkipListener batchSkipListener,
            @Value("${app.batch.chunk-size:500}") int chunkSize
    ) {
        return new StepBuilder("stagePersonsStep", jobRepository)
                .<Person, StagedPerson>chunk(chunkSize, transactionManager)
                .reader(personReader)
                .processor(personItemProcessor)
                .writer(personStageWriter)
                .faultTolerant()
                .skip(InvalidPersonException.class)
                .skipLimit(Integer.MAX_VALUE)
                .listener(batchSkipListener)
                .taskExecutor(batchTaskExecutor)
                .build();
    }

    @Bean
    public Step exportOrderedPersonsStep(
            JobRepository jobRepository,
            PlatformTransactionManager transactionManager,
            JdbcCursorItemReader<PersonCsv> orderedStageReader,
            FlatFileItemWriter<PersonCsv> personFileWriter,
            @Value("${app.batch.chunk-size:500}") int chunkSize
    ) {
        return new StepBuilder("exportOrderedPersonsStep", jobRepository)
                .<PersonCsv, PersonCsv>chunk(chunkSize, transactionManager)
                .reader(orderedStageReader)
                .writer(personFileWriter)
                .build();
    }

    @Bean
    public Job exportPersonsJob(
            JobRepository jobRepository,
            Step stagePersonsStep,
            Step exportOrderedPersonsStep,
            BatchJobListener batchJobListener
    ) {
        return new JobBuilder("exportPersonsJob", jobRepository)
                .listener(batchJobListener)
                .start(stagePersonsStep)
                .next(exportOrderedPersonsStep)
                .build();
    }
}
