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

Build both extensions for DuckDB v2.0.1. The write test uses the catalog append callback from the [Hudi writer PR](https://github.com/alitrack/duckdb-hudi/pull/36).

Start the usual test environment, then seed the Hudi tables with Spark 3.5 and the Hudi bundle. Run the Hudi SQLLogicTest with the same S3 credentials and endpoint available to the Hudi extension's object-store client.

```sh
cd test
docker compose run --rm --no-deps \
  -v "$PWD/seed_hudi_data_spark.py:/opt/spark/work-dir/seed_hudi_data_spark.py:ro" \
  --entrypoint /opt/spark/bin/spark-submit spark-seeder \
  --packages org.apache.hudi:hudi-spark3.5-bundle_2.12:1.0.2 \
  --master local[2] \
  /opt/spark/work-dir/seed_hudi_data_spark.py
cd ..
AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin AWS_REGION=us-east-1 \
  AWS_ENDPOINT_URL=http://localhost:9000 AWS_ALLOW_HTTP=true \
  AWS_VIRTUAL_HOSTED_STYLE_REQUEST=false HMS_HUDI_TEST_AVAILABLE=1 \
  ./build/release/test/unittest 'test/sql/hudi/*'
```

The seeder defaults to the Compose services and `sample_db`. Set `HMS_URI`, `HUDI_TEST_S3_ENDPOINT`, `HUDI_TEST_BUCKET`, or `HUDI_TEST_DATABASE` in the seeder environment to use another test deployment. The checked-in SQLLogicTest uses `sample_db`.

To exercise writes, use fresh seed data and pass the paths to both locally built extensions to the test runner. If HTTPFS is already installed, the runner loads it by name. For Silo, set `--s3-endpoint`, `--bucket`, `--key-id` and `--secret` to the test deployment's write credentials. `--hms-uri` defaults to `thrift://localhost:9083`.

```sh
python3 test/hudi_hms_write.py \
  --duckdb build/release/duckdb \
  --hms-extension build/release/extension/hive_metastore/hive_metastore.duckdb_extension \
  --hudi-extension /path/to/hudi.duckdb_extension
```

The test appends to the Hive-synced CoW and MoR realtime tables, checks snapshots through both the catalog name and the direct S3 URI, and verifies one completed commit per append. It also checks that empty and oversized inserts, read-only catalog writes, explicit Hudi metadata writes, and writes to the MoR read-optimized alias leave the timeline unchanged.
