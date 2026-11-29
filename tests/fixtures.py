"""Small synthetic schema examples, not captured output from particular Slurm releases."""
import json


def write_queue(directory, shape):
    def number(value, is_set=True):
        if shape == "legacy":
            return value if is_set else 4294967294
        return {"set": is_set, "infinite": False, "number": value}

    jobs = []
    for job_id, name, state, array_id, task_id in [
        (101, "z-training", "RUNNING", 0, None),
        (102, "a-training", "RUNNING", 0, None),
        (103, "waiting", "PENDING", 0, None),
        (104, "array-task", "RUNNING", 104, 0),
    ]:
        stdout = directory / f"{job_id}.out"
        stderr = directory / f"{job_id}.err"
        stdout.write_text(f"old line\nstdout {job_id}\nlast stdout {job_id}\n")
        stderr.write_text(f"old line\nstderr {job_id}\nlast stderr {job_id}\n")
        jobs.append({
            "job_id": job_id, "name": name, "account": "test-account",
            "partition": "test", "user_name": "test-user",
            "nodes": "" if state == "PENDING" else "node01",
            "batch_host": "node01",
            "job_state": state if shape == "legacy" else [state],
            "state_reason": "Priority" if state == "PENDING" else "None",
            "array_job_id": number(array_id),
            "array_task_id": number(task_id or 0, task_id is not None),
            "submit_time": 1800000000 if shape == "legacy" else number(1800000000),
            "start_time": (0 if state == "PENDING" else 1800000010)
                if shape == "legacy" else number(0 if state == "PENDING" else 1800000010),
            "end_time": 1800003600 if shape == "legacy" else number(1800003600),
            "standard_output": str(stdout), "standard_error": str(stderr),
        })
    path = directory / "squeue.json"
    path.write_text(json.dumps({"jobs": jobs}))
    return path, jobs
