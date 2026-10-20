## 1. Overview

The ingest script downloads two Kaggle datasets, keeps a new snapshot only when the data has changed, and writes one metadata record per run.

| Item | Value |
|---|---|
| Script | `src/ingest/download_kaggle.py` |
| Config | `config/config.yaml` |
| Run mode | Manual, from a local machine (scheduling is planned) |
| Safe to rerun | Yes. Unchanged data creates no new snapshot. |

## 2. Prerequisites

- Python 3.10 or newer (`python --version`)
- Git
- A Kaggle account with an API token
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

Never commit credentials or paste them into logs, tickets, or chat.

**Check that auth works:**
```
kaggle datasets list -s reviews
```
A table of results means it works.

## 4. Run and verify

From the project root, with the virtual environment active:

```
python src/ingest/download_kaggle.py
```

**Success looks like this:**
- The last log line is `Run summary: {...}` with `new` or `unchanged` for each dataset.
- The exit code is `0` (`echo $LASTEXITCODE`).
- First run: one folder per dataset under `data/raw/<dataset>/`, one JSON file per dataset under `data/metadata/<dataset>/`, and a log file in `logs/`.
- Rerun with unchanged data: summary shows `unchanged`, no new folder under `data/raw`, and one new metadata record per dataset.

### Exit codes

| Code | Meaning |
|---|---|
| `0` | Every dataset finished (`new` or `unchanged`) |
| `1` | At least one dataset failed. The summary line shows which. |

One failed dataset does not stop the others.

## 5. Configuration reference

All settings are in `config/config.yaml`. Relative paths are resolved against the project root, so the script works from any folder.

| Key | Purpose |
|---|---|
| `paths.raw_base` | Committed snapshots |
| `paths.staging_dir` | Temporary download area. Must be on the same drive as `raw_base` so the final move is atomic. |
| `paths.metadata_dir` | One JSON record per run per dataset |
| `paths.log_dir` | Daily log files (`ingest_<date>.log`) |
| `settings.checksum_algorithm` | Hash algorithm, `sha256` by default. Records store the algorithm used. |
| `settings.log_level` | `DEBUG`, `INFO`, or `WARNING` |
| `datasets` | List of `name` and `kaggle_id`. Add an entry to ingest another dataset. |

**Add a dataset:** append a `name` (lowercase, underscores) and its `kaggle_id` (`owner/dataset-name`) under `datasets`. No code change is needed.

## 6. Output layout

```
data/
├── raw/<dataset>/<UTC timestamp>/      committed snapshots, never modified
├── staging/                            temporary, cleared on each run
└── metadata/<dataset>/<timestamp>.json one record per run
logs/ingest_<date>.log
```

Timestamps are UTC in the form `2026-10-20T16-52-20Z` (hyphens instead of colons so they are valid Windows file names).

### Metadata record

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

## 7. Maintenance

- **Growth:** every run writes a metadata record, including unchanged runs. Snapshots only accumulate when the data changes. No retention policy exists yet.
- **Logs:** one file per day, never pruned automatically.
- **Changing the hash algorithm:** old and new hashes are not comparable. The script treats a mismatch as changed and stores a new snapshot.