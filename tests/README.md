# Slurm compatibility tests

The suite focuses on the jobs table, job details (`I`), and stdout/stderr access
(`Space`, `Ctrl+Space`, `L`, `E`, `Ctrl+L`, `Ctrl+E`). Textual runs headlessly;
no interactive terminal or screenshots are required.

## Fast fixture tests

Use Python 3.10+ in a virtual environment:

```bash
python -m pip install -e . -r tests/requirements.txt
python -m pytest -q
```

Live Slurm tests skip outside the containers. `fixtures.py` generates a small
queue and temporary log files, with scalar and structured numeric fields and
string/list states. These are synthetic schema cases, not captured output from
specific versions. There are no private cluster captures or absolute fixture
paths. Settings are isolated before importing the app; update checks are disabled.

Checks include normal/pending/array jobs, array task zero, job details, both log
streams, the peek line limit, missing logs, empty queues, external viewer command
dispatch, and selection/sort preservation after refresh. External viewers are
intercepted so tests cannot launch a blocking `tail -f` or `less`.

Narrow-screen tests use a wide 40-job table to check horizontal and vertical
scroll preservation over repeated manual and timer refreshes. They also check
cursor/sort stability and scroll bounds when the queue shrinks or becomes empty.

Log-path regressions supply `%x_%j.out` templates alongside resolved
`stdout_expanded`/`stderr_expanded` filenames. They check both previews and all
four viewer shortcuts after sorting, separate and shared stdout/stderr files,
and fallback when expanded fields are absent, null, or empty. The resolved path
must win even if a file with the literal template name exists.

Preview regressions also cover malformed UTF-8, truncated multibyte characters,
legacy non-UTF-8 bytes, and invalid bytes before the retained tail. Both stdout
and stderr previews must preserve readable text and valid Unicode while replacing
undecodable bytes with `�` and respecting the line limit.

## Real Slurm in Docker

The host needs Docker and Python 3.8+; Python dependencies are installed inside
the images. From the repository root:

```bash
# Every major release series, one pinned patch release per series:
python tests/slurm/run.py

# A quicker selection:
python tests/slurm/run.py 21.08 26.11

# Show exact pinned versions and source checksums:
python tests/slurm/run.py --list
```

The matrix is in `slurm/versions.json`. Slurm major releases use year.month
versioning: 21.08, 22.05, 23.02, 23.11, 24.05, 24.11, 25.05, 25.11, 26.05, and
26.11. The initial pins are the latest stable patches listed on **2026-11-29** in
the [SchedMD downloads](https://download.schedmd.com/slurm/), verified against
SchedMD's [SHA256 list](https://download.schedmd.com/slurm/SHA256). Update this
single matrix when adding releases; CI reads it directly. Prereleases and
individual patch-version permutations are excluded.

Each image builds unmodified upstream Slurm, starts MUNGE, `slurmctld`, and
`slurmd` in one disposable container, and runs the full test suite. Batch jobs
produce real stdout/stderr files; held jobs and an array exercise pending and
array rows. The live test uses `MOCK=False` and the real `squeue --json` command,
then opens the resulting table, details, and logs through the UI. Teardown cancels
the synthetic jobs and stops the daemons. No host Slurm installation, exposed
ports, privileged container, or cgroup mounts are needed. Slurm 23.02 also starts
local MariaDB and `slurmdbd`: its JSON parser requires accounting/QOS metadata to
serialize complete queue records. Other series use no accounting database.

Initial source builds take several minutes and need internet access. Docker
caches the compiler/Slurm layers for later runs. The runner continues to other
selected series after a failure and exits nonzero if any series fails. JUnit
reports and the synthetic real `squeue` output are saved to
`test-results/<series>/` (ignored by Git). Bind-mounted results may be owned by
root on Linux because the disposable cluster runs as root inside the container.

`.github/workflows/tests.yml` runs fixtures and all Slurm series on pull requests,
pushes to main, or manual dispatch, caches builds per series, and uploads results.

## Scope

This is a small single-node compatibility cluster with cgroup enforcement
disabled and accounting enabled only where the JSON serializer requires it.
It validates CLI JSON parsing and headless UI behavior,
including reading logs actually written by batch jobs. It does not validate
`sacct` history, SSH, GPU monitoring, scheduler policy, multi-node execution, or
interactive terminal suspension/viewer rendering.
