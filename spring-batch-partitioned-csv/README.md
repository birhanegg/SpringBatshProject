# Partitioned Spring Batch CSV ETL

Spring Batch project -- ETL

## Design / Strategy

### Goal
- Read `input-csv.txt` (up to 10,000 rows or more).
- Validate input format:
  - `firstName`: exactly 16 chars
  - `lastName`: exactly 21 chars
  - `dob`: exactly 10 chars and `YYYY-MM-DD` date
- Write `csv-output.txt` with:
  - `sequenceNumber` (10-digit zero-padded)
  - `firstName` (16 chars)
  - `lastName` (21 chars)
  - `dob` (`YYYY-MM-DD`)
  - `processDate` (`YYYY-MM-DD`)

### Batch architecture
**1. Master partition step (`masterStep`)**
   - Counts total lines in input file.
   - Splits line ranges using `LineRangePartitioner`.
   - Runs worker partitions concurrently via thread pool.

**2. Worker chunk step (`workerStep`)**
   - `PartitionedCsvItemReader` reads only the assigned range.
   - `PersonProcessor` creates output with padded/truncated fixed lengths and 10-digit sequence.
   - Partition writer writes to a temp output file per partition (`part-partition-*.csv`).

**3. Merge step (`mergeStep`)**
   - `MergeOutputTasklet` merges all partition temp files into final `csv-output.txt`.
   - Cleans temp files after merge.

### Why this scales for 10k rows
- Data is split into partitions (line ranges), so each worker thread handles only part of the file.
- Chunk processing reduces commit overhead.
- Grid size and thread pool are configurable in `application.properties`.

## Project Structure
- `src/main/java/com/example/partitionedcsv/config/BatchConfig.java`: job/step wiring
- `src/main/java/com/example/partitionedcsv/batch/reader/*`: partition-scoped item reader
- `src/main/java/com/example/partitionedcsv/batch/processor/*`: item transformation logic
- `src/main/java/com/example/partitionedcsv/batch/writer/*`: output field extraction for CSV writer
- `src/main/java/com/example/partitionedcsv/batch/partitioner/*`: line-range partition creation
- `src/main/java/com/example/partitionedcsv/batch/listener/*`: per-partition output file setup
- `src/main/java/com/example/partitionedcsv/batch/tasklet/*`: merge phase tasklet
- `src/main/resources/application.properties`: all runtime configuration
- `data/input-csv.txt`: sample input
- `data/output/csv-output.txt`: generated output

## Configuration (`application.properties`)
```properties
app.batch.input-file=./data/input-csv.txt
app.batch.output-dir=./data/output
app.batch.final-output-file=csv-output.txt
app.batch.chunk-size=1000
app.batch.grid-size=4
app.batch.thread-pool-size=4
```

## Run
```bash
mvn spring-boot:run
```

After successful run, check:
- `data/output/csv-output.txt`