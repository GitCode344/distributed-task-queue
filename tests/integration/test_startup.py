import os
import signal
import subprocess
import sys
from queue import Queue, Empty
from threading import Thread
from time import monotonic

import pytest

from test_environment import (
    TEST_DATABASE_URL,
    TEST_REDIS_URL,
)


pytestmark = pytest.mark.integration


@pytest.mark.parametrize(
    "module,started,stopped",
    [
        (
            "app.services.dispatcher_runner",
            "Outbox dispatcher started",
            "Outbox dispatcher stopped",
        ),
        (
            "worker.consumer",
            "Worker started",
            "Worker stopped",
        ),
    ],
)
def test_module_startup_and_graceful_shutdown(
    clean_test_state, module, started, stopped
):
    env = os.environ.copy()

    assert env["DATABASE_URL"] == TEST_DATABASE_URL

    assert env["REDIS_URL"] == TEST_REDIS_URL

    process = subprocess.Popen(
        [sys.executable, "-m", module],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env,
        bufsize=1,
    )

    messages = Queue()
    output = []

    def read_output():
        for line in process.stdout:
            output.append(line)
            messages.put(line)

    reader = Thread(
        target=read_output,
        daemon=True,
    )

    reader.start()

    try:
        deadline = monotonic() + 15
        startup_confirmed = False

        while monotonic() < deadline:
            try:
                line = messages.get(timeout=0.2)
            except Empty:
                if process.poll() is not None:
                    break
                continue

            if started in line:
                startup_confirmed = True
                break

        assert startup_confirmed, "".join(output)
        assert process.poll() is None

        process.send_signal(signal.SIGTERM)

        assert process.wait(timeout=15) == 0

        reader.join(timeout=5)

        assert stopped in "".join(output)
        assert "Traceback" not in "".join(output)

    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)

        reader.join(timeout=5)
        process.stdout.close()
