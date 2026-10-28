# Design & Decisions

How each stage works and why it is built this way. For setup and operations, see the Runbook.

## Stage 1: Ingest

`src/ingest/download_kaggle.py` downloads each dataset listed in `config/config.yaml`, stores a snapshot only when the data has changed, and writes a metadata record for every run.

### How it works

1. Authenticate with the Kaggle API once per run.
2. Download each dataset into `data/staging/<name>/` (never directly into `raw`).
3. Compute a SHA-256 hash for every extracted file.
4. Compare against the last stored snapshot.
5. **Changed or first run:** move the staged files into `data/raw/<name>/<UTC timestamp>/`, then write a `new` metadata record.
6. **Unchanged:** discard the staged files and write an `unchanged` metadata record that points to the matching snapshot.

### Design decisions

- **Staging, then atomic rename.** A crash mid-download never leaves a half-written folder in `raw`.
- **Move data first, then write the record.** The metadata record is the source of truth. A snapshot folder without a record is treated as uncommitted.
- **Checksums over timestamps.** Hashing file contents detects real changes, so re-downloading identical data never creates a duplicate snapshot.
- **Extracted files are hashed, not the zip.** Zip files embed timestamps and compression details, so identical data can produce different zip hashes.
- **Files tracked by relative path.** Nested datasets are supported, and same-named files in different folders do not collide.
- **Immutable snapshots.** Nothing in `raw` is ever overwritten. Each observed version is kept, and a second snapshot on the same day is possible if the data changes.
- **Failures are isolated and logged once.** One dataset failing does not stop the others. Each traceback is logged at a single point, and the run summary reports every result.
- **UTC everywhere.** Snapshot folders, metadata records, and log files all use UTC, so timestamps line up across artifacts.
- **Config over code.** Datasets, paths, hash algorithm, and log level live in `config.yaml`. Adding a dataset needs no code change.

## Stage 2: Process with Spark

`src/transform/spark_job.py` reads the latest committed raw snapshots, cleans and combines them, runs quality checks, and writes one partitioned Parquet table to `data/processed/reviews/`.

**Result:** 161 Google Play reviews + 10,585 App Store reviews (3 exact duplicates removed) = **10,746 rows**.

### Data quality issues found

<img width="817" height="296" alt="image" src="https://github.com/user-attachments/assets/5a44b5ee-30ad-48d1-899d-b8abbe093586" />

### Model decision

Nothing to join, so the job **unions** both sources into one review table with a `platform` column. The key is `(platform, review_id)`. Fields that exist on one side only (`thumbs_up`, `app_version`, `is_edited`, `app_id`) stay null on the other side.

### Source notes

- The Google source does not name its app, so `app_name` for Google rows is the dataset title.
- 8,972 WhatsApp reviews remain after deduplication, because the 3 duplicates were WhatsApp reviews.

### How it works

1. Resolve the latest snapshots through the ingest metadata (never a hardcoded folder). Skip if these snapshots were already processed.
2. Read both sources with explicit schemas. Malformed rows stop the job (`FAILFAST`).
3. Clean each source: rename to snake_case, parse timestamps, cast types, flatten the nested developer response, and deduplicate App Store reviews on `_id`.
4. Conform and union into one table, adding derived columns (`review_date`, `review_year`, `review_length`, `has_developer_response`) and lineage columns (`source_snapshot`, `processed_at`).
5. Run six quality checks. Any failure stops the job before anything is written.
6. Write Parquet to `data/processed/_staging/`, read it back to verify the row count, then swap it into `data/processed/reviews/`.
7. Write a run record to `data/processing_runs/`.

**Quality checks:** row counts reconcile, no nulls in key fields, rating between 1 and 5, `(platform, review_id)` unique, no future review dates, zero timestamp parse failures.

### Design decisions

- **Explicit schemas.** They act as a contract with the source and avoid an inference pass. CSV schemas apply by position, so `enforceSchema=False` makes Spark validate the header instead of silently shifting columns.
- **Parse failures are counted, not hidden.** `try_to_timestamp` turns a bad value into null (Spark 4 runs in ANSI mode, where `to_timestamp` raises), and a quality check requires zero failures.
- **Timestamps are assumed UTC.** Three of the four source timestamp columns carry no timezone. The session timezone is set to UTC in one place. The fourth states `Z` and is parsed from the data.
- **Union by name.** `unionByName(allowMissingColumns=True)` matches columns by name, and a fixed column list sets the output order.
- **Quality gate before the write.** Checks run in a single aggregation, so Spark scans the data once. A failure publishes nothing. This was tested by deliberately failing a check: the job exited with code 1, and the published table and run records were untouched.
- **Checks run on the executors, not the driver.** The six checks are one aggregation that returns a single row, so the driver never receives review data. Checked in the Spark UI: the final stage reads 68 B in 1 record. The scan stage reads the full table (2.9 MiB) from the cache, and its only sizeable output is a 1.2 MiB shuffle of distinct `(platform, review_id)` keys between executors for the uniqueness check. At larger scale that exact distinct count is the part that would grow, and the alternatives are an approximate count or a grouped duplicate check.
<img width="911" height="198" alt="image" src="https://github.com/user-attachments/assets/5ec49405-3bbf-481c-9396-1e8ee0b4306d" />

- **Staging, verify, swap.** A crash or a bad write never reaches the published table. The run record is written last.
- **Idempotent.** The output is a pure function of the input snapshots, so rerunning is safe, and the run record lets the job skip repeat work.
- **Partitioned by `platform` and `review_year`.** `repartition` before `partitionBy` gives one file per folder. At about 10,700 rows partitioning is not needed for performance. It demonstrates the pattern, and at this size it produces small files.
- **Core count is a named constant.** `local[*]` ties behavior to the host machine, so the session uses an explicit `local[4]`, set in one place (`spark_session.py`). On a cluster the master would be passed at `spark-submit`, not set in code.

## Stage 3: Load into external tables

`src/load/load_tables.py` runs `sql/create_tables.sql` against a persistent Hive metastore (embedded Derby, stored in `data/catalog/`). It defines an external table over `data/processed/reviews/` and validates it against the Stage 2 run record.

**Result:** `reviews_db.reviews`, a Parquet external table with 10,746 rows and 22 registered partitions.

### Table design

| Item | Choice |
|---|---|
| Table | `reviews_db.reviews` |
| Type | External. `DROP TABLE` removes the definition and leaves the files. |
| Format | Parquet (snappy), as written by Stage 2 |
| Columns | 20 data columns, with comments as a light data dictionary, plus 2 partition columns declared in `PARTITION BY`. |
| Partitioned by | `platform`, `review_year` (matches the folder layout) |
| Key | `(platform, review_id)` |

Three views answer the business questions: `v_rating_by_app_year`, `v_developer_response_rate`, and `v_review_length_by_rating`. They are plain aggregations. Ratings and response rates are not comparable across platforms, because the apps, countries, years, and sampling all differ. Google is a 161-row sample, and the App Store crawl captured few developer responses.

### How it works

1. Check that Parquet files and a successful Stage 2 run record exist.
2. Run the DDL, which is idempotent: create the database, create the external table at the configured location, register the existing partition folders with `MSCK REPAIR TABLE`, and create the views.
3. Validate the table: its type is `EXTERNAL`, its row count equals the run record, its per-platform counts match, and every partition folder on disk is registered.
4. Log the query plan for a filtered query to show partition pruning, and print a sample of each view.

### Design decisions

- **External, not managed.** The pipeline owns the files. `--demo-drop` drops the table, confirms all 22 Parquet files are still on disk, and recreates the table from them.
- **Column types match the Parquet files exactly.** A table type that differs from the file type can fail at read time.
- **Partition columns are declared only in `PARTITIONED BY`,** not in the column list, because they live in the folder names and not in the Parquet files. The metastore doesn’t discover new folders by itself, so `MSCK REPAIR TABLE` registers them.
- **Pruning is visible.** A filter on `platform` and `review_year` appears under `PartitionFilters` in the plan, so Spark reads one folder instead of 22.
- **The load is validated against Stage 2.** Row counts and partitions are compared with the run record and the folders on disk, which ties the stages together.
- **Idempotent DDL with a templated location.** The SQL file has no machine-specific path, and rerunning it is safe.
- **Views, not extra tables.** The data is one wide table with no real dimension attributes, so views answer the questions without duplicating data.
- **Embedded Derby metastore.** Simple and local, but it allows one session at a time. A production setup would use a shared metastore (Hive Metastore or AWS Glue) and object storage.
