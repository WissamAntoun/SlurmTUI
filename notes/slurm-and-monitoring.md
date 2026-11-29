# Slurm data and SSH access

## Command boundary — `src/slurmtui/slurm_utils.py`

| Function | Live command / result |
| --- | --- |
| `get_running_jobs()` | `squeue -u <current-user> --json`, or `squeue --json` for all users; ascending job-ID dictionary |
| `get_old_jobs()` | `sacct --json --starttime <start> --endtime <end>`; descending job-ID dictionary |
| `get_resources()` | `sinfo --json`; partition-name-keyed resource summaries |

`SQUEUE_ARGS` is appended to both queue and accounting commands. `ACCOUNTS` filters
queue and accounting records locally after JSON parsing. `get_user()` caches
`USER`, falling back to `USERNAME`, then `unknown`.

Mock mode substitutes `get_fake_squeue`, `get_fake_sacct`, and `get_fake_sinfo`.
These read the configured debug JSON file, or return empty `jobs`/`sinfo` arrays.
A debug path alone does not enable mock mode.

The command helpers suppress subprocess stderr. A nonzero query returns `None`;
missing executables return `CommandNotFoundError` objects. JSON decoding and schema
errors are not generally caught here.

The README states Slurm 21.08+ for JSON and 24.05+ for history. These are project
requirements, not version checks performed by the app.

## Record shapes and shared helpers

Queue records are retained largely as returned by Slurm. `normalize_queue_job()`
wraps legacy scalar `array_job_id` and `array_task_id` values in `set`/`number`
dictionaries for the UI, treating null and Slurm's NO_VAL/INFINITE sentinels as
unset. Existing dictionary forms and other fields are preserved. The main table
expects fields such as `job_id`, `job_state`,
`array_job_id`, `array_task_id`, `submit_time`, `start_time`, and `end_time`.
Accounting records instead use `state.current`, `array.job_id`,
`array.task_id`, and `time.submission/start/end`.

- `get_time()` accepts an integer timestamp or a dictionary's `number` field.
- `check_for_state()` handles a state string or list. `get_rich_state()` produces
  Rich markup and also handles stringified lists and pending-deletion annotations.
- `get_start_and_end_time_string()` formats queue timestamps and relative waiting
  or remaining time. History has its own `get_time_strings()` in `old_jobs.py`.
- Array/reason detection helpers decide which table columns are relevant.
- Mock relative time is anchored to the latest submission in the queue fixture,
  cached by settings. Nonempty fixtures therefore need valid submission times.

## Resource aggregation

`get_resources()` groups `sinfo` entries by `partition.name`. It accumulates node,
CPU, and GPU totals/allocation and tracks idle, mixed, and other node states.
Since sinfo reports mixed nodes as allocated, the helper separates them to avoid
double-counting in cards.

`parse_gres_count()` extracts GPU type/count from supported GRES strings, including
typed GPUs. `(null)` GPU-type strings are not supported by this main-branch
parser. Counts per node are multiplied by group size.
Features provide a fallback label where the GPU type is unknown or absent.

For detail rows, each listed node receives the group's memory maximum and an
equal share of group CPU and allocated-memory totals. These are aggregate-derived
figures, not a separate hardware query for each node.

`expand_hostlist()` supports comma-separated hosts and bracket ranges with zero
padding, such as `node[01-03,05]`. `build_node_to_jobs()` uses it to map running jobs
onto nodes, keeping a short summary of each job. General recursive expansion of
multiple bracket groups in a single hostname is not implemented.

## Cancellation, logs, and interactive SSH

These actions live in `main.py` and screens, outside the query helpers:

- Cancellation calls `scancel <job-id>`, an array-task ID, or the array parent ID
  after confirmation. Mock mode suppresses `scancel`.
- Queue log actions share `get_job_log_path()`, preferring nonempty
  `stdout_expanded`/`stderr_expanded` over `standard_output`/`standard_error`.
  This uses Slurm's resolved filenames instead of literal `%x`/`%j` templates.
  Absent, null, or empty expanded fields fall back to the original fields for
  older JSON schemas; the app does not perform filename-pattern expansion itself.
  History already uses the expanded fields. Files must be visible locally.
- External viewers and interactive SSH use shell commands. Interactive SSH uses
  the job's `batch_host`; mock handling has a limitation recorded in
  [known issues](known-issues.md).
