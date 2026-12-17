import os
import signal
import time

import pytest

from .conftest import HqEnv
from .utils import wait_for_job_state, wait_for_worker_state
from .utils.job import default_task_output


def test_submit_mn(hq_env: HqEnv):
    hq_env.start_server()
    hq_env.start_workers(2)

    hq_env.command(["submit", "--nodes=3", "--", "bash", "-c", "sleep 1; echo ${HQ_NUM_NODES}; cat ${HQ_NODE_FILE}"])
    time.sleep(0.5)
    table = hq_env.command(["job", "info", "1"], as_table=True)
    table.check_row_value("Resources", "nodes: 3")
    table.check_row_value("State", "WAITING")

    hq_env.start_workers(2)

    wait_for_job_state(hq_env, 1, "RUNNING")

    table = hq_env.command(["task", "list", "1"], as_table=True)
    ws = table.get_column_value("Worker")[0].split("\n")
    assert len(ws) == 3
    assert set(ws).issubset(["worker1", "worker2", "worker3", "worker4"])

    wait_for_job_state(hq_env, 1, "FINISHED", timeout_s=1.2)
    with open(default_task_output(1)) as f:
        assert f.readline() == "3\n"
        hosts = f.read().rstrip().split("\n")
        assert hosts == ws
    # assert len(nodes) == 3


def test_reservation_in_mn(hq_env: HqEnv):
    hq_env.start_server()
    hq_env.command(["submit", "--nodes=3", "--", "bash", "-c", "sleep 3"])
    workers = hq_env.start_workers(3, args=["--heartbeat=500ms", "--idle-timeout=1s"])
    wait_for_job_state(hq_env, 1, "FINISHED")
    hq_env.check_running_processes()
    time.sleep(2)
    for w in workers:
        hq_env.check_process_exited(w, expected_code=None)


def test_failed_mn_task(hq_env: HqEnv):
    hq_env.start_server()
    hq_env.start_workers(3)
    hq_env.command(["submit", "--nodes=3", "--", "bash", "-c", "exit 1"])
    wait_for_job_state(hq_env, 1, "FAILED")

    table = hq_env.command(["task", "list", "1"], as_table=True)
    ws = table.get_column_value("Worker")[0].split("\n")
    assert len(ws) == 3
    assert set(ws).issubset(["worker1", "worker2", "worker3"])


def test_cancel_mn_task_running(hq_env: HqEnv):
    hq_env.start_server()
    hq_env.start_workers(3)
    hq_env.command(["submit", "--nodes=3", "--", "bash", "-c", "sleep 10"])
    wait_for_job_state(hq_env, 1, "RUNNING")
    hq_env.command(["job", "cancel", "1"])
    wait_for_job_state(hq_env, 1, "CANCELED")
    hq_env.command(["submit", "--nodes=3", "--", "bash", "-c", "exit 0"])
    wait_for_job_state(hq_env, 2, "FINISHED")


def test_cancel_mn_task_waiting(hq_env: HqEnv):
    hq_env.start_server()
    hq_env.start_worker()
    hq_env.command(["submit", "--nodes=2", "--", "bash", "-c", "sleep 10"])
    wait_for_job_state(hq_env, 1, "WAITING")
    hq_env.command(["job", "cancel", "all"])
    wait_for_job_state(hq_env, 1, "CANCELED")


@pytest.mark.parametrize("root", (True, False))
def test_worker_lost_mn_task(hq_env: HqEnv, root: bool):
    hq_env.start_server()
    hq_env.start_workers(3, cpus=1)
    hq_env.command(["submit", "--nodes=3", "--", "bash", "-c", "sleep 2"])
    wait_for_job_state(hq_env, 1, "RUNNING")

    table = hq_env.command(["task", "list", "1"], as_table=True)
    ws = table.get_column_value("Worker")[0].split("\n")
    worker_ids = [int(w[len("worker") :]) for w in ws]
    hq_env.kill_worker(worker_ids[0 if root else 1])
    if root:
        wait_for_job_state(hq_env, 1, "WAITING")
        hq_env.start_workers(1, cpus=1)
    wait_for_job_state(hq_env, 1, "FINISHED")


def test_submit_mn_different_groups(hq_env: HqEnv):
    hq_env.start_server()
    hq_env.start_workers(2, args=["--group=g1"])
    hq_env.start_workers(2, args=["--group=g2"])

    hq_env.command(["submit", "--nodes=3", "--", "uname"])
    time.sleep(0.5)
    table = hq_env.command(["job", "info", "1"], as_table=True)
    table.check_row_value("State", "WAITING")
    hq_env.start_workers(1, args=["--group=g2"])
    wait_for_job_state(hq_env, 1, "FINISHED")


def test_scheduler_unschedulable_mn_blocker(hq_env: HqEnv):
    """
    Reproducer for #1121
    """
    hq_env.start_server()
    hq_env.start_worker(cpus=1, args=["--group=groupA"])
    hq_env.start_worker(cpus=1, args=["--group=groupB"])

    hq_env.command(["submit", "--priority=10", "--nodes=2", "--time-request=1h", "--", "sleep", "60"])
    hq_env.command(["submit", "--priority=0", "--array=1-5", "--cpus=1", "--", "sleep", "1"])
    wait_for_job_state(hq_env, [2], "FINISHED")


def test_submit_mn_time_request(hq_env: HqEnv):
    hq_env.start_server()
    hq_env.start_workers(2)
    hq_env.start_workers(1, args=["--time-limit=1s"], final_check=False)
    hq_env.command(["submit", "--nodes=3", "--time-request=2s", "--", "uname"])
    time.sleep(0.7)
    table = hq_env.command(["job", "info", "1"], as_table=True)
    table.check_row_value("State", "WAITING")
    hq_env.start_workers(1, args=["--time-limit=3s"])
    wait_for_job_state(hq_env, 1, "FINISHED")


def test_submit_mn_complex_hostname(hq_env: HqEnv):
    hq_env.start_server()
    hq_env.start_worker(hostname="cn690.karolina.it4i.cz")
    hq_env.start_worker(hostname="cn710.karolina.it4i.cz")

    hq_env.command(["submit", "--nodes=2", "--", "bash", "-c", "sleep 1; cat ${HQ_NODE_FILE}; cat ${HQ_HOST_FILE}"])
    wait_for_job_state(hq_env, 1, "FINISHED")
    with open(default_task_output(1)) as f:
        hosts = f.read().rstrip().split("\n")
        assert sorted(hosts[:2]) == ["cn690", "cn710"]
        assert sorted(hosts[2:4]) == ["cn690.karolina.it4i.cz", "cn710.karolina.it4i.cz"]


@pytest.mark.parametrize("paused_worker", (1, 2))
def test_worker_lost_mn_task_before_start(hq_env: HqEnv, paused_worker: int):
    """
    A worker of a multi-node task is lost (heartbeat timeout) before the task is reported
    as running. When it is the root worker, the server used to crash in Job::set_waiting_state.
    """
    hq_env.start_server()
    workers = hq_env.start_workers(2, cpus=1, args=["--heartbeat=500ms"])

    # Freeze the worker: the connection stays open, but no heartbeats or messages are sent
    os.killpg(os.getpgid(workers[paused_worker - 1].pid), signal.SIGSTOP)

    hq_env.command(["submit", "--nodes=2", "--", "bash", "-c", "sleep 1"])

    # Heartbeat is lost after 2x the heartbeat interval; the server must survive it.
    # Release builds abort on panic; debug builds unwind and the panic is swallowed by
    # the worker's connection task, so check the server log as well.
    time.sleep(2)
    hq_env.check_running_processes()
    with open(hq_env.work_path / "server.out") as f:
        assert "panicked" not in f.read()
    wait_for_worker_state(hq_env, paused_worker, "HEARTBEAT LOST")
    hq_env.kill_process(f"worker{paused_worker}", signal=signal.SIGKILL)

    hq_env.start_worker(cpus=1)
    wait_for_job_state(hq_env, 1, "FINISHED")
