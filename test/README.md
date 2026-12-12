# Testing this extension

This directory contains all the tests for this extension. The `sql` directory holds tests that are written as [SQLLogicTests](https://duckdb.org/dev/sqllogictest/intro.html). DuckDB aims to have most its tests in this format as SQL statements.

## Test Environment Setup

Testing this extension requires a running Hive Metastore instance with sample data. The test environment includes:
- Hive Metastore (with PostgreSQL backend)
- MinIO (S3-compatible storage)
- Spark seeder (populates sample test data)

## Running Tests

The root Makefile provides several targets for testing:

```bash
# Full integration test: builds, starts env, runs tests, cleans up
make test-all

# Manual control - start the test environment
make test-env-start

# Run tests only (environment must be running)
make test-run

# Stop the test environment
make test-env-stop

# Run tests without Docker (requires external HMS)
make test
# or
make test_debug
```

## Test Data

The `seed_hive_data_spark.py` script creates sample tables in various formats:
- **Parquet**: customers, reviews, type_test, decimal_partitioned, multi_partition
- **Delta Lake**: products
- **CSV**: orders
- **Iceberg**: inventory (if available)
- **Avro**: shipments (if available)

These tables test different storage formats, partitioning strategies, and type mappings to ensure the extension works correctly with the Hive ecosystem.

## Optional Hudi integration test

Start the usual test environment, then seed the Hudi tables with Spark 3.5 and the Hudi bundle. DuckDB 2.0.1 loads the community Hudi extension. Pass the S3 credentials and endpoint to the test process through the environment. Run DuckDB in UTC to match the Spark container when generating Hudi commit timestamps.

```sh
cd test
docker compose run --rm --no-deps \
  -v "$PWD/seed_hudi_data_spark.py:/opt/spark/work-dir/seed_hudi_data_spark.py:ro" \
  --entrypoint /opt/spark/bin/spark-submit spark-seeder \
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2 \
  --master local[2] \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  /opt/spark/work-dir/seed_hudi_data_spark.py
cd ..
TZ=UTC AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin AWS_REGION=us-east-1 \
  AWS_ENDPOINT_URL=http://localhost:9000 AWS_ALLOW_HTTP=true \
  AWS_VIRTUAL_HOSTED_STYLE_REQUEST=false HMS_HUDI_TEST_AVAILABLE=1 \
  ./build/release/test/unittest '*test/sql/hudi/*'
```

The SQLLogicTests cover INSERT, UPDATE, DELETE with duplicate matches, and write rejections. They restore the fixture rows and leave the write commits in the timeline.

For the Python write tests, reseed the Hudi fixtures and pass the path to the locally built HMS extension and to the installed community Hudi 0.5.0 extension. If HTTPFS is already installed, the runner loads it by name. For Silo, set `--s3-endpoint`, `--bucket`, `--key-id` and `--secret` to the test deployment's write credentials. `--hms-uri` defaults to `thrift://localhost:9083`.

```sh
TZ=UTC python3 test/hudi_hms_write.py \
  --duckdb build/release/duckdb \
  --hms-extension build/release/extension/hive_metastore/hive_metastore.duckdb_extension \
  --hudi-extension /path/to/community/hudi.duckdb_extension
```

The runner inserts, updates, and deletes through the Hive-synced CoW and MoR realtime names. It checks current and historical snapshots via direct S3 reads and verifies one completed commit per mutation. Empty mutations, oversized inserts, writes to read-only names, and attempts to modify protected Hudi fields are checked against the timeline.

Run the same command with `--expect-old-hudi` and a path to a Hudi 0.4.0 build to verify that reads still work and each write reports the 0.5.0 requirement. For S3 fixtures, supply the `AWS_*` environment variables used by the older reader.
