package com.example.partition.listener;

import com.example.partition.model.PartitionRow;
import com.example.partition.model.Person;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.SkipListener;
import org.springframework.stereotype.Component;

/**
 * Logs records skipped during read, process, or write phases.
 */
@Component
public class BatchSkipListener implements SkipListener<Person, PartitionRow> {

    private static final Logger logger = LoggerFactory.getLogger(BatchSkipListener.class);

    @Override
    public void onSkipInRead(Throwable throwable) {
        logger.warn("Skipping record during read because {}", throwable.getMessage());
    }

    @Override
    public void onSkipInProcess(Person item, Throwable throwable) {
        logger.warn("Skipping person id={} name='{}' because {}", item.id(), item.name(), throwable.getMessage());
    }

    @Override
    public void onSkipInWrite(PartitionRow item, Throwable throwable) {
        logger.warn("Skipping partition row sourceId={} because {}", item.sourceId(), throwable.getMessage());
    }
}
