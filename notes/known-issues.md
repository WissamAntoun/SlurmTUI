# Known issues and review observations

Recorded from source inspection on **2026-11-29**. These were not runtime-tested
or fixed during the documentation task. Recheck the code before acting; remove
or update resolved entries and record the work in a daily log.

## CLI/documentation mismatch

The README shows `--update-interval`, but the parser defines `--update_interval`.
Because unknown options are forwarded, the hyphenated form becomes a Slurm
argument rather than changing the interval. The README also shows a standalone
`--` separator for forwarding options; the code assigns `remaining_args` without
explicitly removing that separator. Verify/fix forwarding before relying on it.
The README's claim of filtering by any column is not reflected in a general
column-filter/search UI in the current source.

## Accounting defaults and missing-command handling

`get_old_jobs()` references `OLD_JOB_START_TIME` and `OLD_JOB_END_TIME` when explicit
arguments are absent, whereas the settings fields are `OLD_JOBS_START_TIME` and
`OLD_JOBS_END_TIME`. The current history screen normally supplies both arguments,
which avoids those fallback attribute accesses.

`OldJobsScreen.on_mount()` does not explicitly handle a returned
`CommandNotFoundError` before array detection/table construction, unlike the main
and resource views. Missing `sacct` needs a consistent error path.

## Mock mode and process boundaries

`slurmcommand_executor(..., mock=settings.MOCK)` captures its default when the
module is imported, before CLI overrides. Enabling `--mock` later may therefore
leave interactive SSH execution using the earlier value. External log viewers
are also live operations in mock mode.

Mock relative-time calculation sorts queue submissions and takes the last one;
calling that helper with an empty queue fixture would fail. An empty main queue
does not normally reach timestamp formatting.

## Python compatibility

`setup.py` declares Python >=3.6 and advertises older classifiers, while current
source includes dataclasses and evaluated `X | None` annotations. The supported
Python minimum needs validation and aligned metadata.
