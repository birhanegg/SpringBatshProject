package com.example.partitionedcsv.batch.partitioner;

import org.springframework.batch.core.partition.support.Partitioner;
import org.springframework.batch.item.ExecutionContext;

import java.util.HashMap;
import java.util.Map;

public class LineRangePartitioner implements Partitioner {

    private final long totalLines;

    public LineRangePartitioner(long totalLines) {
        this.totalLines = totalLines;
    }

    @Override
    public Map<String, ExecutionContext> partition(int gridSize) {
        Map<String, ExecutionContext> partitions = new HashMap<>();
        if (totalLines == 0) {
            return partitions;
        }

        // Split input line indexes into near-equal ranges for parallel workers.
        long targetSize = (long) Math.ceil((double) totalLines / gridSize);
        long start = 0;
        int partitionNumber = 0;

        while (start < totalLines) {
            long end = Math.min(start + targetSize - 1, totalLines - 1);
            ExecutionContext context = new ExecutionContext();
            context.putLong("start", start);
            context.putLong("end", end);
            context.putString("partitionName", "partition-" + partitionNumber);
            partitions.put("partition-" + partitionNumber, context);
            start = end + 1;
            partitionNumber++;
        }
        return partitions;
    }
}
