package com.example.partition.partitioner;

import java.util.LinkedHashMap;
import java.util.Map;

import org.springframework.batch.core.partition.support.Partitioner;
import org.springframework.batch.item.ExecutionContext;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Splits the person table id range into execution contexts for parallel workers.
 */
public class IdRangePartitioner implements Partitioner {

    private final JdbcTemplate jdbcTemplate;

    public IdRangePartitioner(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    @Override
    public Map<String, ExecutionContext> partition(int gridSize) {
        // Determine full id boundaries currently stored in the table.
        Long minId = jdbcTemplate.queryForObject("SELECT MIN(id) FROM person", Long.class);
        Long maxId = jdbcTemplate.queryForObject("SELECT MAX(id) FROM person", Long.class);

        if (minId == null || maxId == null) {
            // Empty table: return one "no-op" partition so the step can complete gracefully.
            ExecutionContext context = new ExecutionContext();
            context.putLong("minId", 1L);
            context.putLong("maxId", 0L);
            context.putString("partitionName", "part-0000");
            return Map.of("partition0", context);
        }

        // Approximate number of ids per partition (minimum 1 to avoid infinite loops).
        long targetSize = Math.max(1L, ((maxId - minId + 1) / gridSize));
        Map<String, ExecutionContext> result = new LinkedHashMap<>();

        // Build contiguous [minId, maxId] ranges consumed by workerStep instances.
        long start = minId;
        int partitionNumber = 0;
        while (start <= maxId) {
            long end = Math.min(start + targetSize - 1, maxId);
            ExecutionContext context = new ExecutionContext();
            context.putLong("minId", start);
            context.putLong("maxId", end);
            context.putString("partitionName", "part-%04d".formatted(partitionNumber));
            result.put("partition" + partitionNumber, context);
            start = end + 1;
            partitionNumber++;
        }
        return result;
    }
}
