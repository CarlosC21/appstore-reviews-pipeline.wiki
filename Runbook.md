# Runbook

Operating guide for the pipeline. For how it works and why, see Design & Decisions.

## 1. Overview

| Stage | Script | Output |
|---|---|---|
| 1. Ingest | `src/ingest/download_kaggle.py` | `data/raw/` snapshots and `data/metadata/` records |
| 2. Process | `src/transform/spark_job.py` | `data/processed/reviews/` (Parquet) and `data/processing_runs/` records |
| 3. Load | `src/load/load_tables.py` with `sql/create_tables.sql` | External table `reviews_db.reviews` and three views, in a Hive metastore under `data/catalog/` |

All three stages are run manually from a local machine (scheduling is planned) and are safe to rerun.

## 2. Prerequisites

- Python 3.10 or newer (`python --version`)
- Git
- A Kaggle account with an API token
- A JDK for Spark (Java 17 or newer for Spark 4). Check with `java -version`.
- **Windows only:** `winutils.exe` and `hadoop.dll` for Spark writes (see Setup)
- Windows PowerShell commands are shown. On Mac/Linux, activate the environment with `source venv/bin/activate`.

## 3. Setup

```
git clone <repo-url>
cd <repo-folder>
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### Kaggle credentials

Create a token in your Kaggle account settings, then use **one** of these:

| Method | Where |
|---|---|
| Environment variable (current terminal only) | `$env:KAGGLE_API_TOKEN = "<token>"` |
| Environment variable (persistent) | `setx KAGGLE_API_TOKEN "<token>"`, then restart the terminal and VS Code |
| Token file | `C:\Users\<you>\.kaggle\access_token` (`~/.kaggle/access_token` on Mac/Linux) |
| Legacy file | `C:\Users\<you>\.kaggle\kaggle.json` |

**Check that auth works:**
```
kaggle datasets list -s reviews
```

### Spark on Windows

Spark's local file writes call Hadoop code that needs two native helpers on Windows. Linux and cloud storage do not need this. Stages 2 and 3 both use it.

1. Find the Hadoop version PySpark bundles: `Get-ChildItem venv\Lib\site-packages\pyspark\jars\hadoop-client-api-*.jar`
2. Put `winutils.exe` and `hadoop.dll` in `<folder>\bin\`, for example `C:\hadoop\hadoop-win-utils\bin\`. Community builds lag behind Spark's bundled Hadoop. Build 3.3.6 worked against Hadoop 3.5.0 here. These are unsigned third-party binaries, so check the source first.
3. Set `HADOOP_HOME` to the folder that **contains** `bin` (not `bin` itself): `setx HADOOP_HOME "C:\hadoop\hadoop-win-utils"`, then restart the terminal and VS Code.

The scripts add `%HADOOP_HOME%\bin` to `PATH` themselves, so you do not need to edit `PATH`. If `HADOOP_HOME` is missing, they stop immediately with a clear message.

## 4. Run and verify

From the project root, with the virtual environment active.

### Stage 1: Ingest

```
python src/ingest/download_kaggle.py
```

- The last log line is `Run summary: {...}` with `new` or `unchanged` for each dataset.
- First run: one folder per dataset under `data/raw/<dataset>/`, a metadata record under `data/metadata/<dataset>/`, and a log file in `logs/`.
- Rerun with unchanged data: `unchanged`, no new folder under `data/raw`, and one new metadata record per dataset.

### Stage 2: Process

```
python src/transform/spark_job.py            # process the latest snapshots, skip if already done
python src/transform/spark_job.py --force    # reprocess even if already done
```

- **Success:** a `Rows in:` line, six `[PASS]` lines, then `Published 10746 rows to ...\data\processed\reviews`.
- **Rerun with the same snapshots:** `Inputs unchanged since run <timestamp>: nothing to do`. This is normal, and `--force` overrides it.
- **A failed check:** a `[FAIL]` line and a `DataQualityError`. Nothing is published and no run record is written.

### Stage 3: Load

```
python src/load/load_tables.py               # create or refresh the table and views, then validate
python src/load/load_tables.py --demo-drop   # also drop the table and show the files survive
```

- **Success:** four `[PASS]` lines (`table_is_external`, `row_count_matches_run_record`, `platform_counts_match`, `all_partitions_registered`), `Plan:` lines showing `PartitionFilters`, three view samples, and exit code `0`.
- **Run it after every Stage 2 run.** The table does not discover new partition folders on its own, and the load script registers them.
- **`--demo-drop`:** logs `Dropped reviews_db.reviews. 22 Parquet files are still on disk`, then recreates the table and validates it again.
- Run Stage 3 only when no other Spark session is open. The metastore allows one session at a time.

### Exit codes

| Code | Meaning |
|---|---|
| `0` | Success (or, for Stage 2, nothing to do) |
| `1` | At least one dataset failed (Stage 1), or the job failed (Stages 2 and 3). The log shows why. |

One failed dataset does not stop the others in Stage 1.

## 5. Configuration reference

All settings are in `config/config.yaml`. Relative paths are resolved against the project root, so the scripts work from any folder.

| Key | Purpose |
|---|---|
| `paths.raw_base` | Committed raw snapshots |
| `paths.staging_dir` | Temporary download area. Must be on the same drive as `raw_base` so the final move is atomic. |
| `paths.metadata_dir` | One ingest record per run per dataset |
| `paths.log_dir` | Daily log files (`ingest_<date>.log`, `transform_<date>.log`, `load_<date>.log`) |
| `paths.processed_base` | Parquet output. The job also uses `_staging` under it. |
| `paths.run_records_dir` | One record per successful Stage 2 run |
| `paths.catalog_dir` | Hive metastore (embedded Derby), warehouse, and scratch folders for Stage 3 |
| `settings.checksum_algorithm` | Hash algorithm, `sha256` by default |
| `settings.log_level` | `DEBUG`, `INFO`, or `WARNING` |
| `datasets` | List of `name` and `kaggle_id`. Add an entry to ingest another dataset. |
| `transform.google_app_name` | App name for the Google data (the file does not name its app). The job refuses to run with a blank or `TODO` value. |
| `transform.partition_columns` | Output partition columns, `[platform, review_year]` |

**Add a dataset to ingest:** append a `name` (lowercase, underscores) and its `kaggle_id` (`owner/dataset-name`) under `datasets`. Processing it in Stage 2 also needs a schema and cleaning function.

## 6. Output layout

```
data/
├── raw/<dataset>/<UTC timestamp>/                    committed snapshots, never modified
├── staging/                                          temporary, cleared on each run
├── metadata/<dataset>/<timestamp>.json               one ingest record per run
├── processed/
│   ├── _staging/                                     temporary Spark output
│   └── reviews/platform=<name>/review_year=<yyyy>/   published Parquet, one file per folder
├── processing_runs/<timestamp>.json                  one record per successful Stage 2 run
└── catalog/                                          metastore, warehouse, scratch (table definitions only, no review data)
logs/ingest_<date>.log, logs/transform_<date>.log, logs/load_<date>.log
```

Timestamps are UTC in the form `2026-10-20T16-52-20Z` (hyphens instead of colons so they are valid Windows file names).

### Ingest metadata record

```json
{
  "dataset": "google_reviews",
  "kaggle_id": "hassaanmustafavi/google-play-app-reviews-dataset",
  "run_timestamp": "2026-10-20T16-52-20Z",
  "status": "new",
  "algorithm": "sha256",
  "files": {
    "GooglePlay_App_Data.csv": {"size_bytes": 38030, "hash": "<sha256, shortened here>"}
  },
  "snapshot_dir": "google_reviews/2026-10-20T16-52-20Z",
  "matches_snapshot": null
}
```

| Field | Meaning |
|---|---|
| `status` | `new` (data stored) or `unchanged` (identical to the last stored snapshot) |
| `snapshot_dir` | Folder under `raw_base`. `null` when unchanged. |
| `matches_snapshot` | For unchanged runs, the snapshot this run matched. `null` when new. |

A download counts as **unchanged** only if the algorithm matches and every file's name, size, and hash is identical to the last `new` record.

### Stage 2 run record

```json
{
  "run_timestamp": "2026-10-23T14-50-00Z",
  "status": "success",
  "inputs": {"google_reviews": "2026-10-21T15-05-31Z", "ios_dataset": "2026-10-21T15-05-32Z"},
  "rows": {"google": 161, "ios_raw": 10588, "ios_after_dedup": 10585,
           "ios_duplicates_removed": 3, "output": 10746},
  "quality_checks": [{"name": "row_reconciliation", "passed": true, "detail": "..."}],
  "output_path": "data/processed/reviews",
  "partition_columns": ["platform", "review_year"],
  "format": "parquet (snappy)",
  "spark_version": "4.2.0"
}
```

Stage 2 skips when the newest successful record's `inputs` match the latest raw snapshots and the output folder exists. Stage 3 reads the same record to validate the table.

## 7. Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `Could not find kaggle.json` or a 401 error | Credentials not found | Check the env var is set **in this terminal** (`Test-Path env:KAGGLE_API_TOKEN`) or the file is in `.kaggle\`. Restart the terminal after `setx`. |
| 403 or 404 from Kaggle | Token rejected, terms not accepted, or wrong `kaggle_id` | Regenerate the token, accept the dataset terms in a browser, and copy `owner/dataset-name` from the dataset URL. |
| `running scripts is disabled on this system` | PowerShell execution policy | `Set-ExecutionPolicy -Scope CurrentUser -ExecutionPolicy RemoteSigned` |
| `HADOOP_HOME is not set` | Windows Spark setup missing | See Spark on Windows above |
| `Hadoop bin directory does not exist: ...\bin` | `HADOOP_HOME` points one folder too high | Point it at the folder that contains `bin` |
| `UnsatisfiedLinkError ... NativeIO$Windows.access0` | `hadoop.dll` not found, or a build that does not match | Check that `bin` holds the real `hadoop.dll` (not an empty file). Try another build version. |
| `Set transform.google_app_name in config.yaml` | Placeholder app name | Set the real app name |
| `[FAIL] <check>` and `DataQualityError` (Stage 2) | The data broke a quality rule | Read the failing check's detail in the log. Nothing was published. Fix the cause and run with `--force`. |
| `nothing to do` | These snapshots were already processed | Expected. Use `--force` to reprocess. |
| `No Parquet files under ...` or `No successful Stage 2 run record found` (Stage 3) | Stage 2 has not run | Run `spark_job.py` first |
| `[FAIL] all_partitions_registered` (Stage 3) | Partition folders exist that the table does not know about | Rerun the load script, which registers them with `MSCK REPAIR TABLE` |
| `Another instance of Derby may have already booted the database` | Another Spark session is using the catalog | Close it (check for leftover Python processes) and rerun |
| `HiveConf of name ... does not exist`, `METASTORE_FILTER_HOOK will be ignored`, `Namespace reviews_db was created concurrently` | Hive warnings | Ignore |
| `FutureWarning ... pandas >= 3.0.0` | PySpark and pandas 3 | Harmless here, since nothing uses `toPandas()` or pandas UDFs |
| `SUCCESS: The process with PID ... has been terminated` | Windows cleaning up Spark's child processes | Ignore |

## 8. Maintenance and limitations

- **Growth:** every ingest run writes a metadata record, including unchanged runs. Raw snapshots only accumulate when the data changes. Stage 2 overwrites `data/processed/reviews` on each reprocess, and run records accumulate. No retention policy exists yet.
- **Logs:** one file per day per stage, never pruned automatically.
- **Changing the hash algorithm:** old and new hashes are not comparable. Ingest treats a mismatch as changed and stores a new snapshot.
- **Catalog:** `data/catalog` holds table definitions only. Deleting it loses them, and rerunning Stage 3 recreates them from the Parquet files. Rerun Stage 3 after every Stage 2 run so new partitions are registered.
- **Crash recovery:** a raw snapshot folder with no metadata record is uncommitted. Staging folders are cleared at the start of the next run. If Stage 2 dies between its two publish renames, `reviews` can be missing while `reviews_previous` exists. Rename it back, or rerun with `--force`.
- **Limitations:** no lock against overlapping runs, no retries for transient network errors, a single-session embedded metastore, and timestamps without a timezone are assumed to be UTC.
