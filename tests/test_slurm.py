"""Real squeue JSON and real batch-job logs; only run in the disposable container."""
import json
import os
from pathlib import Path
import subprocess
import time

import pytest

from slurmtui import main
from slurmtui.screens import SortableDataTable
from slurmtui.slurm_utils import check_for_state

from tests.ui_helpers import exercise_details_and_logs, table_row

pytestmark = pytest.mark.slurm


@pytest.fixture(scope="module")
def live_jobs(tmp_path_factory):
    version = subprocess.check_output(["squeue", "--version"], text=True).strip()
    expected_version = os.environ["SLURM_TEST_VERSION"]
    assert version.split()[-1] in {expected_version, expected_version.removesuffix("-2")}
    directory = tmp_path_factory.mktemp("slurm-jobs")
    ids = []

    def submit(name, *extra):
        job_id = int(subprocess.check_output([
            "sbatch", "--parsable", "--job-name", name, "--account", "test-account",
            "--output", str(directory / (name + ".out")),
            "--error", str(directory / (name + ".err")),
            "--time", "5:00", *extra, "--wrap",
            f"echo 'stdout {name}'; echo 'stderr {name}' >&2; sleep 240",
        ], text=True).strip().split(";")[0])
        ids.append(job_id)
        return job_id

    try:
        running_id = submit("z-running", "--oversubscribe")
        second_id = submit("a-running", "--oversubscribe")
        pending_id = submit("held", "--hold")
        array_id = submit("array", "--hold", "--array", "0-1")
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            payload = subprocess.check_output(["squeue", "--json"], text=True)
            jobs = {job["job_id"]: job for job in json.loads(payload)["jobs"]}
            if all(
                job_id in jobs and check_for_state(jobs[job_id]["job_state"], "RUNNING")
                and (directory / (name + ".out")).exists()
                and (directory / (name + ".err")).exists()
                and "stdout" in (directory / (name + ".out")).read_text()
                and "stderr" in (directory / (name + ".err")).read_text()
                for job_id, name in [(running_id, "z-running"), (second_id, "a-running")]
            ):
                break
            time.sleep(0.5)
        else:
            pytest.fail("batch jobs/logs did not become ready; last squeue output:\n" + payload)
        if os.environ.get("SLURMTUI_ARTIFACT_DIR"):
            Path(os.environ["SLURMTUI_ARTIFACT_DIR"], "squeue.json").write_text(payload)
        yield jobs, running_id, second_id, pending_id, array_id
    finally:
        if ids:
            subprocess.run(["scancel", *map(str, ids)], check=False)


async def test_real_jobs_table_details_and_logs(live_jobs, isolated_app):
    jobs, running_id, second_id, pending_id, array_id = live_jobs
    assert isolated_app.MOCK is False
    app = main.SlurmTUI()
    async with app.run_test(size=(200, 45)) as pilot:
        table = app.query_one(SortableDataTable)
        assert table.row_count == len(jobs)
        for job_id, expected_name in [(running_id, "z-running"), (second_id, "a-running")]:
            row = table_row(table, job_id)
            assert row["Name"] == expected_name
            assert row["State"] == "Running"
            assert row["Partition"] == "test"
            assert row["Account"] == "test-account"
            assert row["Node Name"] == "slurmtest"
            assert row["Start/Sub. Time"] and row["End Time"]
        assert table_row(table, pending_id)["State"] == "Pending"
        assert table_row(table, pending_id)["State Reason"]
        assert table_row(table, array_id)["Arr. ID"] == str(array_id)
        await exercise_details_and_logs(app, pilot, jobs[second_id], "stdout a-running", "stderr a-running")
