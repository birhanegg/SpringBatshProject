package com.example.batch.listener;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.JobExecution;
import org.springframework.batch.core.JobExecutionListener;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class BatchJobListener implements JobExecutionListener {

    private static final Logger logger = LoggerFactory.getLogger(BatchJobListener.class);

    private final JdbcTemplate jdbcTemplate;

    public BatchJobListener(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public void beforeJob(JobExecution jobExecution) {
        int deleted = jdbcTemplate.update("DELETE FROM person_export_stage");
        logger.info(
                "Cleared {} staged rows before job {}",
                deleted,
                jobExecution.getJobInstance().getJobName()
        );
    }

    @Override
    public void afterJob(JobExecution jobExecution) {
        logger.info(
                "Job {} finished with status {} and {} skip(s)",
                jobExecution.getJobInstance().getJobName(),
                jobExecution.getStatus(),
                jobExecution.getStepExecutions().stream().mapToLong(stepExecution -> stepExecution.getSkipCount()).sum()
        );
    }
}
