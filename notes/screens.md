# Screens and UI components

All paths below are relative to `src/slurmtui/`.

## Main jobs view — `main.py`

`SlurmTUI` composes a clock header, `SortableDataTable`, and footer. Rows show job
ID, optional array ID/index, name, nodes, partition, start/submission time, end
time, colored state, optional reason, account, and optionally user. Empty results
produce a placeholder row. The title reports total/running/pending-deletion counts
when jobs are present.

Manual and periodic refreshes preserve the table's horizontal and vertical scroll
positions as well as its sort and cursor coordinate. If the queue or column widths
shrink, scrolling clamps to the new bounds, including when the queue becomes empty.

| Key | Action |
| --- | --- |
| `L` / `E` | Open stdout / stderr with the primary viewer |
| `Ctrl+L` / `Ctrl+E` | Open stdout / stderr with the secondary viewer |
| `Space` / `Ctrl+Space` | Peek at the last configured stdout / stderr lines |
| `C` | Exit the current TUI session to SSH into the job's batch host |
| `I` | Inspect the raw job JSON |
| `D` | Confirm cancellation; array jobs have a second whole-array choice |
| `O` | Open accounting history |
| `R` | Open cluster resource overview |
| `S` | Open settings |
| `Ctrl+R` | Refresh immediately |
| `Q` | Quit |

Pending jobs are rejected for log access and connection. Log actions
prefer Slurm's expanded stdout/stderr paths, falling back to the original fields
when expanded values are absent or empty, and check for a locally accessible file.
Viewer commands execute during app
suspension. The command palette exposes settings, quit, help, maximize/minimize,
and screenshot actions.

## Job history — `screens/old_jobs.py`

`OldJobsScreen` is a modal table backed by `sacct` over the configured time window
(default: `now-7days` to `now`). It displays optional array columns and separate
submission/start/end timestamps, including queue/runtime durations.

It supports the same log/peek/info shortcuts as the main table, plus settings and
quit; `Esc` returns to the main view. History uses accounting-specific fields,
including `state.current`, `time`, `array`, `stdout_expanded`, and
`stderr_expanded`. Missing expanded log paths produce a warning. For `less`,
history opens a static file, whereas the main view uses `less +F`.

History loads once on mount. Saving settings from this screen applies the theme,
but does not reload its current history query or replace its captured time window.

## Resource overview and node detail — `screens/resources.py`

`ResourcesScreen` renders one focusable `PartitionCard` per partition, sorted by
name. Each card is a Rich panel with node and CPU allocation bars and, where
available, GPU type/count or feature information. Mixed nodes are counted
separately from fully allocated nodes. Bars use green/yellow/red thresholds.

Click or press `Enter` on a card to open `PartitionDetailScreen`; up/down moves
between cards. The overview refreshes both `sinfo` resource data and an all-users
queue query. Existing account and extra queue filters remain applied to that query.

`PartitionDetailScreen` has a sortable row per node: state, allocated/total CPU,
CPU allocation percentage, memory totals/allocation, optional GRES, features, and
running job IDs/users/names. Per-node resource figures come from sinfo groups,
so some are group-derived estimates. `I` opens the first running job on the
selected node.

Both resource screens support `Ctrl+R`, `Esc`, and `Q`, refresh periodically,
and stop their own timers on unmount. Their allocation displays describe scheduler
allocation rather than measured load.

## Settings and theme picker — `screens/settings.py`

`SettingsScreen` contains explicit controls for the settings fields, a version
label, and a theme-picker button. Opening it starts a background PyPI version
lookup. `Ctrl+S` parses controls, updates the shared settings object, saves JSON,
and dismisses with `True`. `Esc`, `B`, or backspace dismisses with `False`.

`ThemeSelectionScreen` lists Textual's built-in themes. Choosing one previews it
on the app and returns its name to settings. Persistence occurs on settings save;
closing settings without saving does not explicitly undo the preview.

## Info, log peek, and confirmation

| File | Component and behavior |
| --- | --- |
| `screens/info.py` | `InfoScreen` renders syntax-highlighted raw job JSON in a `RichLog`. `S` dismisses with serialized JSON; the caller decides whether to print it. Escape/back keys return. |
| `screens/log_peek.py` | `LogPeekScreen` reads a file as UTF-8 with replacement for undecodable bytes into a bounded `deque`, then displays the last N lines in a `RichLog`. Malformed or incomplete characters display as `�` without discarding readable log content. It is a snapshot with no refresh loop. `Esc`, `Space`, or `Q` closes the popup. |
| `screens/confirm.py` | `get_confirm_screen()` constructs a boolean-result confirmation screen with Yes/No buttons and `Y`/`N` bindings, attempting to suppress inherited actions. Used for cancellation and the array choice. |

## Shared table, columns, styles, and exports

- `screens/sortable_data_table.py`: `SortableDataTable` extends Textual's table
  with clickable header sorting and direction indicators. `sort_column()` sorts
  numeric values before text and unwraps Rich `Text`. `Sort` stores the selected
  column/direction; clearing columns saves the label for `restore_sort()`. The
  requested direction is applied before the label's indicator so descending sorts
  can be restored after a refresh. The
  optional DataFrame loading helper uses pandas if installed.
- `screens/utils.py`: `ColumnManager` maintains an ordered name-to-enabled map,
  allowing array/reason/user columns to appear conditionally.
- `screens/__init__.py`: re-exports screens and shared table types for the main app.
- `css/slurmtui.css`: shared confirmation, settings, and background styles. Local
  `DEFAULT_CSS` blocks supply screen/widget-specific sizing and layout.
