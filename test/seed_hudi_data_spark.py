#!/usr/bin/env python3
"""Seed the opt-in Hive Metastore tests with Hudi v8 tables."""

from seed_hive_data_spark import create_spark_session


def main():
    spark = create_spark_session()
    spark.sql("CREATE DATABASE IF NOT EXISTS sample_db")
    for name, table_type in (
        ("events_cow", "COPY_ON_WRITE"),
        ("events_mor", "MERGE_ON_READ"),
    ):
        location = f"s3a://test-bucket/sample_db.db/{name}"
        options = {
            "hoodie.table.name": name,
            "hoodie.datasource.write.table.type": table_type,
            "hoodie.datasource.write.recordkey.field": "id",
            "hoodie.datasource.write.precombine.field": "ts",
            "hoodie.datasource.write.keygenerator.class": "org.apache.hudi.keygen.NonpartitionedKeyGenerator",
            "hoodie.metadata.enable": "false",
            "hoodie.compact.inline": "false",
            "hoodie.compact.schedule.inline": "false",
            "hoodie.datasource.hive_sync.enable": "true",
            "hoodie.datasource.hive_sync.mode": "hms",
            "hoodie.datasource.hive_sync.metastore.uris": "thrift://hive-metastore:9083",
            "hoodie.datasource.hive_sync.database": "sample_db",
            "hoodie.datasource.hive_sync.table": name,
            "hoodie.datasource.hive_sync.partition_extractor_class": "org.apache.hudi.hive.NonPartitionedExtractor",
            "hoodie.datasource.hive_sync.skip_ro_suffix": "false",
        }
        operations = (
            ("bulk_insert", "overwrite", [(1, "original", 1), (2, "remove", 1)]),
            ("upsert", "append", [(1, "updated", 2), (3, "inserted", 2)]),
            ("delete", "append", [(2, "remove", 3)]),
        )
        for operation, mode, rows in operations:
            spark.createDataFrame(rows, "id long, label string, ts long").write.format(
                "hudi"
            ).options(**options).option("hoodie.datasource.write.operation", operation).mode(
                mode
            ).save(location)
    spark.stop()


if __name__ == "__main__":
    main()
