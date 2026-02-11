# Mini MapReduce (Java)

A simplified single-machine MapReduce framework implemented in Java with parallel map/reduce execution.

## Features
- Parallel Map stage (thread pool)
- Partitioning (hash-based)
- Shuffle & group-by-key
- Parallel Reduce stage
- Example: WordCount

## Requirements
- Java 17+ (or Java 11+ should work)
- Maven 3.8+

## Run (WordCount)
```bash
mvn -q -DskipTests package
java -jar target/mini-mapreduce-1.0.0.jar --input data/input --output data/output --reducers 2 --mappers 4
```

## Input
Place one or more `.txt` files under `data/input/`.

## Output
Results are written to:
- `data/output/part-r-00000`
- `data/output/part-r-00001`
...
