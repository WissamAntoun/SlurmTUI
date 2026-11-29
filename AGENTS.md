# Working on SlurmTUI

## Start here

SlurmTUI is a Python terminal app built with Textual and Rich. It queries Slurm
command-line tools for jobs and resources, and can open SSH sessions to job nodes.
The package lives in `src/slurmtui`; `setup.py` defines installation and CLI aliases.

Before changing code:

1. Read [notes/README.md](notes/README.md) and the notes relevant to the task.
2. Read the latest dated entries in [logs/](logs/), then check `git status --short`.
3. Inspect the current implementation. Notes describe the code at their last
   update; resolve discrepancies against source and update the notes.

## Code map

| Area | Source |
| --- | --- |
| CLI, main jobs table, actions, app lifecycle | `src/slurmtui/main.py` |
| Slurm queries, JSON interpretation, resource aggregation | `src/slurmtui/slurm_utils.py` |
| Settings model, persistence, update-check state | `src/slurmtui/utils.py` |
| History, resources, settings, dialogs, table widget | `src/slurmtui/screens/` |
| Shared Textual styles | `src/slurmtui/css/slurmtui.css` |
| Version and distribution configuration | `src/slurmtui/_version.py`, `setup.py` |

## Implementation conventions

- Follow the existing Python/Textual structure and local style. Keep Slurm data
  handling in `slurm_utils.py` and UI in screens.
- Preserve compatibility with the Slurm JSON forms already handled: state values
  may be strings or lists, and some numeric/time values are nested dictionaries.
  Queue and accounting records have different schemas.
- Use stable table row keys to identify selected jobs/nodes after sorting.
- Preserve sort and scroll state across refreshes. Stop and restart timers
  deliberately when opening screens.
- Return worker-thread UI updates through Textual's `call_from_thread`.
- Preserve the job-cancellation confirmation flow, including the separate choice
  between one array task and the whole array.
- Consult [known issues](notes/known-issues.md) before relying on mock mode,
  selection handling, CLI spelling, or package Python-version metadata.
- Keep changes focused on the requested task; record unrelated findings in notes.

## Development and validation

- Install a local development checkout with `python -m pip install -e .` in a
  suitable virtual environment. Use a modern Python interpreter; the declared
  Python 3.6 minimum is inconsistent with current source syntax.
- Install test dependencies with `python -m pip install -e . -r tests/requirements.txt`
  and run fixture/UI tests with `python -m pytest -q`. Live Slurm tests skip
  outside Docker; `python tests/slurm/run.py` tests all pinned major series, or
  accepts selected series such as `21.08 26.11`. See `tests/README.md` for scope.
  There is no lint configuration. Report exactly what ran.
- A syntax check is `python -m compileall -q src`; it does not validate imports,
  Textual behavior, or Slurm integration.
- For local UI work, use mock JSON with `MOCK` enabled and an isolated
  `SLURMTUI_SETTINGS` path. Importing `slurmtui.utils` loads and writes settings.
  Mock mode does not cover every external action; see the development notes.
- Exercise affected screens and keyboard actions when runtime dependencies and
  suitable fixtures are available. Distinguish fixture checks from cluster checks.
- Do not use release workflows as validation: they publish packages and create
  tags/releases. Version changes belong to explicitly requested release work.

## Maintain the project memory

- Keep `notes/` as the current design and code reference. Update relevant notes
  when behavior, module responsibilities, setup, or known limitations change.
- Record each day's work in `logs/YYYY-MM-DD.md`, using the user's local date
  (Europe/Paris unless specified otherwise). Create files on days work occurs.
- Append a new session section if that day's log already exists. Preserve earlier
  entries and do not invent work for past or future dates.
- Include the request, changes and decisions, validation results, and unresolved
  items. Record meaningful outcomes rather than a command-by-command transcript.
- Keep credentials, private cluster/job data, and large raw JSON out of notes and
  logs. Link to source paths and use small synthetic examples when needed.

See [the log convention](logs/README.md) and
[development reference](notes/configuration-and-development.md) for details.
