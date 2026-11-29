from contextlib import nullcontext
import json
from pathlib import Path

import pytest

from slurmtui import main
from slurmtui.screens import LogPeekScreen, SortableDataTable

from tests.fixtures import write_queue
from tests.ui_helpers import exercise_details_and_logs, log_text, select_job, table_row


@pytest.fixture(params=["legacy", "structured"])
def queue(request, tmp_path, isolated_app):
    path, jobs = write_queue(tmp_path, request.param)
    isolated_app.MOCK = True
    isolated_app.DEBUG_SQUEUE_JSON_PATH = str(path)
    return jobs


@pytest.fixture
def crowded_queue(queue, isolated_app):
    jobs = [
        dict(queue[0], job_id=1000 + index, name=f"training-{index:02d}-with-a-long-name",
             account="account-with-a-long-name-for-horizontal-scrolling")
        for index in range(40)
    ]
    Path(isolated_app.DEBUG_SQUEUE_JSON_PATH).write_text(json.dumps({"jobs": jobs}))
    return jobs


async def test_jobs_details_and_logs(queue, isolated_app):
    isolated_app.CHECK_ALL_JOBS = True
    app = main.SlurmTUI()
    async with app.run_test(size=(200, 45)) as pilot:
        table = app.query_one(SortableDataTable)
        assert table.row_count == 4
        row = table_row(table, 101)
        assert row["Name"] == "z-training"
        assert row["Partition"] == "test"
        assert row["Node Name"] == "node01"
        assert row["Account"] == "test-account"
        assert row["User"] == "test-user"
        assert row["State"] == "Running"
        assert row["Start/Sub. Time"] and row["End Time"]
        assert table_row(table, 103)["State Reason"] == "Priority"
        assert table_row(table, 104)["Arr. ID"] == "104"
        assert table_row(table, 104)["Arr. Idx"] == "0"
        assert table_row(table, 101)["Arr. ID"] == ""
        assert "4 jobs (3 running" in app.title

        await exercise_details_and_logs(app, pilot, queue[1], "last stdout 102", "last stderr 102")
        await pilot.press("space")
        assert "old line" not in log_text(app.screen)
        assert len(app.screen.query_one("RichLog").lines) == 2


@pytest.mark.parametrize("refresh", ["manual", "timer"])
async def test_refresh_preserves_table_scroll(crowded_queue, refresh, monkeypatch):
    calls = []
    query_jobs = main.get_running_jobs

    def tracked_query(*args, **kwargs):
        calls.append(None)
        return query_jobs(*args, **kwargs)

    monkeypatch.setattr(main, "get_running_jobs", tracked_query)
    app = main.SlurmTUI()
    async with app.run_test(size=(80, 15)) as pilot:
        table = app.query_one(SortableDataTable)
        table.sort_on_column("Name", direction=True)
        table.move_cursor(row=15)
        await pilot.pause()
        assert table.max_scroll_x > 40 and table.max_scroll_y > 12
        table.scroll_to(x=40, y=12, animate=False)
        await pilot.pause()
        offset = table.scroll_offset
        assert (offset.x, offset.y) == (40, 12)
        cursor = table.cursor_coordinate
        selected_id = app._get_selected_job(table)["job_id"]

        for _ in range(3):
            previous_calls = len(calls)
            if refresh == "manual":
                await pilot.press("ctrl+r")
            else:
                app._update_timer.stop()
                app._update_timer = app.set_timer(0.01, app._update_job_table)
                await pilot.pause(0.05)
            await pilot.pause()
            assert len(calls) == previous_calls + 1
            assert table.scroll_offset == offset
            assert table.cursor_coordinate == cursor
            assert app._get_selected_job(table)["job_id"] == selected_id
            assert table.sort_column_label == "Name"
            assert table.sort_column.direction is True


@pytest.mark.parametrize("empty", [False, True])
async def test_refresh_clamps_scroll_when_queue_shrinks(crowded_queue, empty, isolated_app):
    app = main.SlurmTUI()
    async with app.run_test(size=(80, 15)) as pilot:
        table = app.query_one(SortableDataTable)
        table.move_cursor(row=30)
        await pilot.pause()
        table.scroll_to(x=table.max_scroll_x, y=table.max_scroll_y, animate=False)
        await pilot.pause()
        offset = table.scroll_offset
        assert offset.x > 0 and offset.y > 0

        jobs = [] if empty else [dict(crowded_queue[0], name="short", account="test")]
        Path(isolated_app.DEBUG_SQUEUE_JSON_PATH).write_text(json.dumps({"jobs": jobs}))
        await pilot.press("ctrl+r")
        await pilot.pause()

        assert table.row_count == 1
        assert table.scroll_x == min(offset.x, table.max_scroll_x)
        assert table.scroll_y == 0
        assert table.cursor_row == 0
        if empty:
            assert table.get_row_at(0)[0] == "No jobs running"
        else:
            assert app._get_selected_job(table)["job_id"] == jobs[0]["job_id"]


@pytest.mark.parametrize("key", ["space", "ctrl+space", "l", "e", "ctrl+l", "ctrl+e"])
async def test_pending_job_has_no_logs(queue, key, monkeypatch):
    app = main.SlurmTUI()
    async with app.run_test() as pilot:
        notices = []
        monkeypatch.setattr(app, "notify", lambda message, **kwargs: notices.append(message))
        select_job(app.query_one(SortableDataTable), 103)
        await pilot.press(key)
        assert not isinstance(app.screen, LogPeekScreen)
        assert any("Pending" in message for message in notices)


async def test_missing_log_is_reported(queue, monkeypatch):
    app = main.SlurmTUI()
    async with app.run_test() as pilot:
        notices = []
        monkeypatch.setattr(app, "notify", lambda message, **kwargs: notices.append(message))
        select_job(app.query_one(SortableDataTable), 101)
        app.running_jobs_dict[101]["standard_output"] = "/does-not-exist/slurmtui.out"
        await pilot.press("space", "l")
        assert len(notices) == 2
        assert all("not found" in message for message in notices)


@pytest.mark.parametrize("key,expected", [
    ("l", "tail -n 10000 -f {out}"), ("e", "tail -n 10000 -f {err}"),
    ("ctrl+l", "less +F {out}"), ("ctrl+e", "less +F {err}"),
])
async def test_external_viewer_uses_sorted_selection(queue, key, expected, monkeypatch):
    app = main.SlurmTUI()
    commands = []
    monkeypatch.setattr(main.os, "system", lambda command: commands.append(command) or 0)
    # A headless driver cannot suspend a terminal; test dispatch/command construction here.
    monkeypatch.setattr(app, "suspend", nullcontext)
    async with app.run_test() as pilot:
        table = app.query_one(SortableDataTable)
        table.sort_on_column("Name", direction=True)
        select_job(table, 102)
        await pilot.press(key)
        assert commands == [expected.format(out=queue[1]["standard_output"], err=queue[1]["standard_error"])]


@pytest.mark.parametrize("shared_log", [False, True])
async def test_expanded_log_paths_take_precedence(queue, shared_log, isolated_app, tmp_path, monkeypatch):
    job = queue[1]
    for stream, standard_field, expanded_field in [
        ("stdout", "standard_output", "stdout_expanded"),
        ("stderr", "standard_error", "stderr_expanded"),
    ]:
        suffix = "out" if stream == "stdout" or shared_log else "err"
        template = tmp_path / f"%x_%j.{suffix}"
        expanded = tmp_path / f"a-training_102.{suffix}"
        # Even if a literal template filename exists, it is not the job's log.
        template.write_text("wrong literal template file\n")
        expanded.write_text("expanded job log\n")
        job[standard_field] = str(template)
        job[expanded_field] = str(expanded)
    with open(isolated_app.DEBUG_SQUEUE_JSON_PATH, "w") as fixture:
        json.dump({"jobs": queue}, fixture)

    app = main.SlurmTUI()
    commands = []
    monkeypatch.setattr(main.os, "system", lambda command: commands.append(command) or 0)
    monkeypatch.setattr(app, "suspend", nullcontext)
    async with app.run_test() as pilot:
        table = app.query_one(SortableDataTable)
        table.sort_on_column("Name", direction=True)
        select_job(table, 102)
        for key, field in [("space", "stdout_expanded"), ("ctrl+space", "stderr_expanded")]:
            await pilot.press(key)
            assert isinstance(app.screen, LogPeekScreen)
            assert app.screen.log_path == job[field]
            assert "expanded job log" in log_text(app.screen)
            assert "wrong literal" not in log_text(app.screen)
            await pilot.press("escape")
        for key, command, field in [
            ("l", "tail -n 10000 -f", "stdout_expanded"),
            ("e", "tail -n 10000 -f", "stderr_expanded"),
            ("ctrl+l", "less +F", "stdout_expanded"),
            ("ctrl+e", "less +F", "stderr_expanded"),
        ]:
            await pilot.press(key)
            assert commands[-1] == f"{command} {job[field]}"
        assert len(commands) == 4


@pytest.mark.parametrize("expanded_value", [None, ""])
async def test_empty_expanded_log_paths_fall_back(queue, expanded_value, isolated_app, monkeypatch):
    for job in queue:
        job["stdout_expanded"] = expanded_value
        job["stderr_expanded"] = expanded_value
    with open(isolated_app.DEBUG_SQUEUE_JSON_PATH, "w") as fixture:
        json.dump({"jobs": queue}, fixture)

    app = main.SlurmTUI()
    commands = []
    monkeypatch.setattr(main.os, "system", lambda command: commands.append(command) or 0)
    monkeypatch.setattr(app, "suspend", nullcontext)
    async with app.run_test() as pilot:
        await exercise_details_and_logs(app, pilot, queue[1], "last stdout 102", "last stderr 102")
        await pilot.press("l", "e", "ctrl+l", "ctrl+e")
        assert commands == [
            f"tail -n 10000 -f {queue[1]['standard_output']}",
            f"tail -n 10000 -f {queue[1]['standard_error']}",
            f"less +F {queue[1]['standard_output']}",
            f"less +F {queue[1]['standard_error']}",
        ]


@pytest.mark.parametrize("log_bytes,expected", [
    (b"old line\nbefore \xe2( after\nlast line\n", "before \ufffd( after\nlast line"),
    ("old line\ncafé — valid UTF-8\npartial ".encode("utf-8") + b"\xe2\x82",
     "café — valid UTF-8\npartial \ufffd"),
    (b"old line\nlegacy byte \xff\nlast line\n", "legacy byte \ufffd\nlast line"),
    (b"x" * 1434 + b"\xe2(\nretained one\nretained two\n", "retained one\nretained two"),
])
async def test_log_peek_tolerates_invalid_utf8(queue, log_bytes, expected):
    job = queue[1]
    for field in ("standard_output", "standard_error"):
        Path(job[field]).write_bytes(log_bytes)

    app = main.SlurmTUI()
    async with app.run_test() as pilot:
        select_job(app.query_one(SortableDataTable), job["job_id"])
        for key, field in [("space", "standard_output"), ("ctrl+space", "standard_error")]:
            await pilot.press(key)
            assert isinstance(app.screen, LogPeekScreen)
            assert app.screen.log_path == job[field]
            assert log_text(app.screen) == expected
            await pilot.press("escape")


async def test_empty_queue_actions(tmp_path, isolated_app):
    path = tmp_path / "empty.json"
    path.write_text(json.dumps({"jobs": []}))
    isolated_app.MOCK = True
    isolated_app.DEBUG_SQUEUE_JSON_PATH = str(path)
    app = main.SlurmTUI()
    async with app.run_test() as pilot:
        assert app.query_one(SortableDataTable).get_row_at(0)[0] == "No jobs running"
        await pilot.press("i", "space", "ctrl+space", "l", "e", "ctrl+r")
        assert app.screen is app.screen_stack[0]
