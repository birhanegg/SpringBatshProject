package com.example.batch.listener;

import com.example.batch.model.Person;
import com.example.batch.model.StagedPerson;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.batch.core.SkipListener;
import org.springframework.stereotype.Component;

@Component
public class BatchSkipListener implements SkipListener<Person, StagedPerson> {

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
    public void onSkipInWrite(StagedPerson item, Throwable throwable) {
        logger.warn("Skipping staged row sourceId={} because {}", item.sourceId(), throwable.getMessage());
    }
}
