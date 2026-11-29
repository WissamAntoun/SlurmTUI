# Configuration and development

## Settings — `src/slurmtui/utils.py`

Preferences default to `~/.config/slurmtui/settings.json`. Set `SLURMTUI_SETTINGS`
before importing the app to use another file. The update-check timestamp always
uses `~/.config/slurmtui/update_check.json`, independently of that override.

`SETTINGS.load()` strips unknown keys, fills defaults, coerces selected types,
validates the theme, and saves the normalized result. Missing/invalid JSON falls
back to defaults and writes them. Merely importing `slurmtui.utils` has this file
write side effect. The `settings` object is shared across the app and screens.

| Field | Default / purpose |
| --- | --- |
| `MOCK` | `False`; replace Slurm query output with fixture JSON |
| `THEME` | `textual-dark`; Textual built-in theme name |
| `UPDATE_INTERVAL` | `10` seconds; main queue interval becomes 50 seconds with all users enabled |
| `CHECK_ALL_JOBS` | `False`; omit the current-user queue restriction |
| `SQUEUE_ARGS` | `None`; extra arguments passed to queue and accounting commands |
| `ACCOUNTS` | `None`; local account allowlist for queue/accounting records |
| `PRIMARY_TEXT_UTIL_CMD` | `tail`; primary viewer for either stdout or stderr |
| `SECONDARY_TEXT_UTIL_CMD` | `less`; secondary viewer for either stdout or stderr |
| `TAIL_LINES` | `10000`; initial lines for tail |
| `PEEK_LINES` | `100`; lines retained in a peek popup |
| `OLD_JOBS_START_TIME` / `OLD_JOBS_END_TIME` | `now-7days` / `now`; accounting query window |
| `DEBUG_SQUEUE_JSON_PATH` | `None`; queue fixture in mock mode |
| `DEBUG_SACCT_JSON_PATH` | `None`; accounting fixture in mock mode |
| `DEBUG_SINFO_JSON_PATH` | `None`; resource fixture in mock mode |

File loading clamps interval/line counts to at least one and normalizes list/path
types. Custom viewer commands support `{log_path}`; file validation appends the
placeholder if absent for commands other than the exact `tail`/`less` shorthands.
The settings UI has its own explicit parsing logic rather than calling the full
file-validation routine on save.

## CLI — `src/slurmtui/main.py`

Supported options as implemented:

```bash
slurmtui --update_interval 5
slurmtui --check_all_jobs
slurmtui --acc account_a,account_b
slurmtui --mock --debug_squeue_json_path /path/to/queue.json
slurmtui --partition=gpu
```

The final example uses `parse_known_args()` to forward the unknown option to
Slurm. Queue debug JSON has a CLI flag; accounting/resource fixture paths are set
through settings. CLI overrides mutate the loaded object in memory; they are not
automatically persisted at startup, but a later settings save persists its values.
See [known issues](known-issues.md) for the README's interval spelling and argument
separator discrepancy.

## Local work and validation

The repository uses setuptools with a `src/` layout. Install in an appropriate
virtual environment:

```bash
python -m pip install -e .
```

`setup.py` pins `rich==14.3.3` and `textual==8.1.1`.
Source also imports `typing_extensions` directly; pandas is optional for
the table's DataFrame helper. The source uses Python 3.10-era union annotations;
the advertised Python 3.6 minimum needs correction/verification against dependencies.

The pytest suite in `tests/` covers the main jobs table, details, log peek and
external viewer dispatch. Install its dependencies with
`python -m pip install -e . -r tests/requirements.txt`, then run
`python -m pytest -q`. It generates small synthetic queue/log fixtures for scalar
and structured JSON fields and skips live Slurm tests outside Docker.

`python tests/slurm/run.py` builds and tests every major Slurm series from 21.08
through 26.11; optional series arguments select a subset. Each container runs a
real controller/node and synthetic batch jobs without privileged mode. Only
Slurm 23.02 adds local MariaDB/slurmdbd because its queue JSON parser requires
accounting/QOS metadata. `tests/slurm/versions.json` pins source versions/checksums and
drives `.github/workflows/tests.yml`. See [the test guide](../tests/README.md) for
coverage, isolation, artifacts, and limitations. There is no lint configuration.

For source edits, a basic syntax check is:

```bash
python -m compileall -q src
```

This checks compilation without importing the app or issuing Slurm commands. It
does not establish dependency compatibility or runtime correctness.

For a local empty-queue UI session after installation:

```bash
SLURMTUI_SETTINGS=/tmp/slurmtui-dev-settings.json python -m slurmtui.main --mock
```

For populated screens, supply synthetic or appropriately sanitized Slurm JSON.
Queue/accounting fixtures need a top-level `jobs` array and the fields consumed by
their respective screens; resources need a top-level `sinfo` array. Configure the
accounting/resource debug paths in the isolated settings file with `MOCK: true`.

Mock query data defaults to empty arrays, so no fixtures are required for the
empty queue. Mock mode does not fully isolate interactive SSH or external log viewers,
and interactive connection has an import-time default issue. Startup may also
check PyPI and write the separate update-check file; opening settings performs
its own version lookup. Use mocks/patches for those boundaries in an offline test
harness rather than treating mock mode as complete process isolation.

For UI behavior changes, check affected keybindings, sorting then selecting a row,
empty results, refresh/screen return, and settings persistence as relevant. Real
interactive SSH behavior requires a suitable cluster. Record which checks
actually ran and any unavailable coverage.

`playground/` is ignored and contains local experiments and potentially large
cluster captures in this checkout. It is not a portable fixture dependency.
`build/`, `dist/`, and egg-info are generated/ignored; edit `src/` instead.

## Version and release files

`src/slurmtui/_version.py` is the version source (0.6.3 at review). `__init__.py`
exports it; `setup.py` reads it and packages the CSS. The three console aliases
all call `slurmtui.main:entry_point`.

Both `.github/workflows/publish-to-pypi.yml` and `publish-to-test-pypi.yml` are
manually dispatched, use Python 3.10, build wheel/sdist, and publish with trusted
publishing. The PyPI workflow creates a GitHub release with distribution assets;
its explicit tag-creation step is commented out. The TestPyPI workflow explicitly
creates and pushes a version tag before publishing. Neither is a local check.

The existing VS Code launch configuration runs the `slurmtui.main` module.
