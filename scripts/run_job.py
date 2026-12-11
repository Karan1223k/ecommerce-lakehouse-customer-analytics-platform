"""Run a Databricks job by name, wait for it, and print each task's result.

Usage:
    uv run python scripts/run_job.py ecom_bronze
    uv run python scripts/run_job.py ecom_bronze --param mode=full
"""

import argparse
import json
import time

from ecom_lakehouse.common.databricks import client


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("job")
    p.add_argument("--param", action="append", default=[], help="notebook parameter key=value")
    args = p.parse_args()
    params = dict(kv.split("=", 1) for kv in args.param)

    w = client()
    jobs = {j.settings.name: j.job_id for j in w.jobs.list(name=args.job)}
    if args.job not in jobs:
        raise SystemExit(f"Job {args.job!r} not found. Run scripts/deploy_databricks.py first.")

    run_id = w.jobs.run_now(jobs[args.job], notebook_params=params or None).run_id
    # Poll ourselves: the SDK's waiter backs off to long sleeps and raises on a failed run,
    # which hides the task output we want to print.
    while True:
        run = w.jobs.get_run(run_id)
        if run.state.life_cycle_state.value in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            break
        time.sleep(5)
    state = run.state.result_state.value if run.state.result_state else run.state.life_cycle_state
    print(f"{args.job}: {state} in {(run.run_duration or 0) / 1000:.0f}s  ({run.run_page_url})")

    for task in run.tasks or []:
        result = task.state.result_state.value if task.state.result_state else ""
        if result in ("UPSTREAM_FAILED", "SKIPPED"):
            print(f"[{task.task_key}] {result}")
            continue
        out = w.jobs.get_run_output(task.run_id)
        if out.error:
            print(f"[{task.task_key}] ERROR: {out.error}")
        elif out.notebook_output and out.notebook_output.result:
            try:
                result = json.loads(out.notebook_output.result)
                print(f"[{task.task_key}]", json.dumps(result, indent=2))
            except json.JSONDecodeError:
                print(f"[{task.task_key}]", out.notebook_output.result)
    return 0 if state == "SUCCESS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
