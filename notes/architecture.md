# Architecture

## Purpose and boundaries

SlurmTUI provides a live jobs table, job history, log access, cancellation, cluster
resource views in a terminal. Textual supplies the app,
screens, widgets, bindings, timers, and workers. Rich supplies styled output and
JSON rendering.

There is no server or database. Slurm remains the source of job/allocation data.
Local JSON files hold preferences and the update-check date.

## Source responsibilities

| Module | Responsibility |
| --- | --- |
| `main.py` | Argument parsing, `SlurmTUI`, live job table, job actions, and post-app command execution |
| `slurm_utils.py` | Slurm subprocess calls, mock inputs, job/state/time helpers, resource aggregation, hostlist expansion |
| `utils.py` | `SETTINGS` dataclass, validation, persistence, module-level `settings`, update-check timestamps |
| `screens/` | Main app's secondary views and reusable presentation components; detailed in [screens.md](screens.md) |
| `css/slurmtui.css` | Shared dialogs/settings styles and screen backgrounds; some widgets also define inline `DEFAULT_CSS` |
| `_version.py`, `__init__.py` | Version/author metadata and public version exports |

## Startup and return actions

1. The `slurmtui`, `slurmui`, and `sui` console aliases call `main.entry_point()`.
2. Importing `utils.py` creates the module-level settings object with `SETTINGS.load()`.
   Loading validates and rewrites an existing settings file or creates defaults.
3. `main()` parses known arguments, overlays supplied values on settings in memory,
   and forwards remaining arguments as `SQUEUE_ARGS`.
4. `main()` repeatedly constructs `SlurmTUI` and calls `app.run()`.
5. On mount, the app sets its theme, queries jobs, builds the table, schedules a
   refresh, and may start a background PyPI version check.
6. An app exit can return `SlurmTUIReturn(action, extra)` to
   `slurmcommand_executor()`: `connect` opens SSH, `print_json` prints Rich JSON,
   `print` prints text and exits, and `quit` exits. After actions that return
   without terminating the process, the outer loop starts a fresh app.

Log viewers follow a different path: they suspend Textual, run an external viewer,
then resume the current app. Log peek stays inside Textual.

## Job table data flow

`get_running_jobs(settings)` returns a job-ID-keyed dictionary sorted by ID.
`SlurmTUI._display_job_table()` rebuilds the visible table from these raw records:

- `ColumnManager` enables array columns, state reasons, and the all-users column
  only when appropriate.
- State/time helpers produce Rich markup and human-readable timestamps.
- Table rows use string job IDs as keys; `_get_selected_job()` resolves the current
  row key back into the dictionary for most actions.
- The table restores the prior sort and clamps the previous cursor coordinate.
  It saves both scroll offsets before clearing and restores them without animation
  after layout recalculates dimensions; offsets clamp to the new scroll limits.
- Cancellation adds IDs to an in-memory pending-deletion list; later refreshes
  remove IDs that disappear from the queue.

The data layer can return `None` on command failure or a `CommandNotFoundError`
object for a missing executable. The latter is returned, not raised; callers need
to handle both cases. Handling differs between screens; see [known issues](known-issues.md).

## Refresh and concurrency

The main jobs table uses a one-shot `set_timer` which schedules another timer
after each refresh. Its interval is `UPDATE_INTERVAL`, multiplied by five when
`CHECK_ALL_JOBS` is true. `Ctrl+R` stops the current timer and refreshes immediately.

Opening history or resources through the main app stops the main
timer until that screen is dismissed. Settings save reapplies the theme and
resets the main timer. Other dialogs do not explicitly pause the main timer.

The resources overview and partition detail each have their own timer at
`UPDATE_INTERVAL` and stop it on unmount. Opening a child screen there does not
explicitly pause the resource screen's timer. History loads on mount and has no
periodic refresh.

Slurm queue/accounting/resource queries run synchronously in screen methods.
Version checks use Textual worker threads and dispatch UI notifications through
`app.call_from_thread`.
