from rich.text import Text
from textual.widgets import RichLog

from slurmtui.screens import InfoScreen, LogPeekScreen, SortableDataTable


def plain(value):
    return value.plain if isinstance(value, Text) else Text.from_markup(str(value)).plain


def table_row(table, job_id):
    labels = [column.label.plain.rstrip(" ▴▾") for column in table.ordered_columns]
    return dict(zip(labels, map(plain, table.get_row(str(job_id)))))


def select_job(table, job_id):
    table.move_cursor(row=table.get_row_index(str(job_id)))


def log_text(screen):
    return "\n".join(line.text for line in screen.query_one(RichLog).lines)


async def exercise_details_and_logs(app, pilot, job, stdout_text, stderr_text):
    table = app.query_one(SortableDataTable)
    # Sort so the visible order differs from the input order.
    table.sort_on_column("Name", direction=True)
    select_job(table, job["job_id"])
    await pilot.press("i")
    assert isinstance(app.screen, InfoScreen)
    assert app.screen.info["job_id"] == job["job_id"]
    assert app.screen.info["name"] == job["name"]
    assert app.screen.query_one(RichLog).lines
    await pilot.press("escape")

    for key, expected, path_field in [
        ("space", stdout_text, "standard_output"),
        ("ctrl+space", stderr_text, "standard_error"),
    ]:
        await pilot.press(key)
        assert isinstance(app.screen, LogPeekScreen)
        assert app.screen.log_path == job[path_field]
        assert expected in log_text(app.screen)
        await pilot.press("escape")

    await pilot.press("ctrl+r")
    assert table.sort_column_label == "Name"
    assert table.sort_column.direction is True
    assert app._get_selected_job(table)["job_id"] == job["job_id"]
