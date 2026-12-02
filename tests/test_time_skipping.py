"""Hermetic time-skipping workflow tests using temporalio.testing.WorkflowEnvironment."""
from __future__ import annotations

import asyncio
import sys
import time
from contextlib import asynccontextmanager

import pytest
from temporalio.testing import WorkflowEnvironment

from legends_temporal import runtime, timers, workflows
from legends_temporal.config import NotifyConfig, Profile


@asynccontextmanager
async def _time_skipping_env():
    try:
        env = await WorkflowEnvironment.start_time_skipping()
    except Exception as exc:  # noqa: BLE001 - skip cleanly only if local test-server binary is unavailable
        pytest.skip(f"Temporal time-skipping test server unavailable in this environment: {exc}")
    async with env:
        yield env


def test_time_skipping_scriptjob_succeeds_and_advances_virtual_clock():
    async def _run():
        async with _time_skipping_env() as env:
            assert env.supports_time_skipping is True
            profile = Profile(
                name="hermetic",
                workflow_queue="ts-control",
                exec_queue="ts-exec",
                interpreter=sys.executable,
            )
            runtime.configure_notify(NotifyConfig(kind="none"))
            job = runtime.code_job(
                "ts-ok-job",
                "Hermetic Time-Skip OK",
                profile.exec_queue,
                sys.executable,
                "print('time-skip-ok')",
                timeout_s=30,
            )
            workers = runtime.build_worker(env.client, "all", profile.workflow_queue, profile.exec_queue)
            worker_tasks = [asyncio.create_task(w.run()) for w in workers]
            try:
                t0_virtual = await env.get_current_time()
                t0_wall = time.monotonic()
                res = await timers.start_timer(
                    env.client,
                    profile,
                    job,
                    delay_s=3600,
                    wait=True,
                    wait_timeout_s=30,
                )
                t1_virtual = await env.get_current_time()
                wall_elapsed = time.monotonic() - t0_wall
                assert (t1_virtual - t0_virtual).total_seconds() >= 3600
                assert res["ok"] is True
                assert res["status"] == "COMPLETED"
                assert res["fires_in_s"] == 3600
                assert res["result"]["job"] == "ts-ok-job"
                assert res["result"]["exit_code"] == 0
                assert wall_elapsed < 30.0
            finally:
                for w in workers:
                    await w.shutdown()
                await asyncio.gather(*worker_tasks, return_exceptions=True)

    asyncio.run(_run())


def test_time_skipping_failed_scriptjob_and_history_diagnose():
    async def _run():
        async with _time_skipping_env() as env:
            profile = Profile(
                name="hermetic",
                workflow_queue="ts-fail-ctl",
                exec_queue="ts-fail-exe",
                interpreter=sys.executable,
            )
            runtime.configure_notify(NotifyConfig(kind="none"))
            job = runtime.code_job(
                "ts-fail-job",
                "Hermetic Time-Skip Fail",
                profile.exec_queue,
                sys.executable,
                "import sys; print('hermetic-boom'); sys.exit(3)",
                timeout_s=30,
            )
            workers = runtime.build_worker(env.client, "all", profile.workflow_queue, profile.exec_queue)
            worker_tasks = [asyncio.create_task(w.run()) for w in workers]
            try:
                res = await timers.start_timer(
                    env.client,
                    profile,
                    job,
                    delay_s=0,
                    wait=True,
                    wait_timeout_s=30,
                )
                assert res["ok"] is False
                assert res["status"] == "FAILED"

                diag = await workflows.history(env.client, res["workflow_id"], diagnose=True)
                assert diag["ok"] is True
                verdict = diag["verdict"]
                assert verdict["status"] == "FAILED"
                assert verdict["failed_activity"] == "run_script"
                assert verdict["script_exit_code"] == 3
                assert verdict["failure_logged"] is True
                assert any("hermetic-boom" in ln for ln in verdict["output_tail"])
            finally:
                for w in workers:
                    await w.shutdown()
                await asyncio.gather(*worker_tasks, return_exceptions=True)

    asyncio.run(_run())
