# pylint: disable=redefined-outer-name,unused-argument,protected-access,import-outside-toplevel,line-too-long,use-implicit-booleaness-not-comparison
# (pytest fixtures are injected by parameter name, tests poke at module internals, and the data tables are wide)
import logging
import os
import subprocess
import sys
import textwrap

import pytest

import mdl_logging

SCRIPTS = os.path.join(os.path.dirname(__file__), "..", "python_scripts")


def run(code, **env):
    """Run code in a fresh interpreter with the logger importable; returns the CompletedProcess."""
    full_env = {**os.environ, "PYTHONPATH": SCRIPTS, "PYTHONDONTWRITEBYTECODE": "1", **env}
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(code)], capture_output=True, text=True, check=False, env=full_env
    )


def test_line_format_and_levels():
    out = run(
        "from mdl_logging import get_logger as g; l=g(); l.info('a'); l.warning('b'); l.error('c'); l.debug('hidden')"
    ).stdout
    lines = out.strip().splitlines()
    assert [l.split(" ", 2)[2].split(":")[0] for l in lines] == ["INFO", "WARNING", "ERROR"]
    assert all(len(l.split(" ")[0]) == 10 and len(l.split(" ")[1]) == 8 for l in lines)


def test_log_level_env():
    out = run("from mdl_logging import get_logger as g; l=g(); l.info('i'); l.warning('w')", LOG_LEVEL="WARNING").stdout
    assert "INFO" not in out and "WARNING: w" in out


def test_bad_log_level_falls_back_to_info():
    assert "INFO: x" in run("from mdl_logging import get_logger as g; g().info('x')", LOG_LEVEL="nonsense").stdout


@pytest.mark.parametrize(
    "raw,secret",
    [
        ("GET http://e/x?X-Emby-Token=abc123&y=1", "abc123"),
        ('{"Username": "a", "pw": "s3cr3t"}', "s3cr3t"),
        ("password=hunter2 failed", "hunter2"),
        ("api_key: KEY9999 bad", "KEY9999"),
    ],
)
def test_secrets_scrubbed(raw, secret):
    assert secret not in mdl_logging.scrub(raw)


def test_exact_env_secret_scrubbed():
    out = run(
        "from mdl_logging import get_logger as g; g().info('conn to host with s0meLongPw failed')",
        PG_PASSWORD="s0meLongPw",
    ).stdout
    assert "s0meLongPw" not in out and "***" in out


def test_multiline_message_is_one_line():
    out = run("from mdl_logging import get_logger as g; g().error('a\\nb\\n  c')").stdout
    assert out.count("\n") == 1 and "a | b | c" in out


def test_exception_type_logged_traceback_only_in_debug():
    code = "from mdl_logging import get_logger as g; l=g()\ntry: 1/0\nexcept Exception: l.error('boom', exc_info=True)"
    quiet = run(code).stdout
    assert "[ZeroDivisionError]" in quiet and "Traceback" not in quiet and quiet.count("\n") == 1
    assert "Traceback" in run(code, LOG_LEVEL="DEBUG").stdout


def test_uncaught_exception_logged_exit_code_one_stderr_clean():
    r = run("from mdl_logging import get_logger as g; g(); raise ValueError('top level')")
    assert r.returncode == 1 and "CRITICAL: Uncaught ValueError: top level" in r.stdout and r.stderr == ""


def test_flushed_even_if_process_dies_without_cleanup():
    r = run("import os; from mdl_logging import get_logger as g; g().info('before death'); os._exit(0)")
    assert "before death" in r.stdout


def test_stderr_stream_keeps_stdout_for_data():
    r = run("from mdl_logging import get_logger as g; g().warning('log'); print('[1]')", MDL_LOG_STREAM="stderr")
    assert r.stdout.strip() == "[1]" and "WARNING: log" in r.stderr


def test_file_rotation_is_size_capped(tmp_path):
    path = tmp_path / "logs" / "app.log"  # directory is created
    run(
        "from mdl_logging import get_logger as g; l=g()\nfor i in range(400): l.info('line %d %s', i, 'x'*50)",
        LOG_FILE=str(path),
        LOG_MAX_BYTES="2000",
        LOG_BACKUPS="3",
    )
    files = sorted(os.listdir(path.parent))
    assert files == ["app.log", "app.log.1", "app.log.2", "app.log.3"]
    assert all(os.path.getsize(path.parent / f) <= 2200 for f in files)


def test_unwritable_log_file_does_not_stop_the_job():
    r = run("from mdl_logging import get_logger as g; g().info('still running')", LOG_FILE="/proc/nope/app.log")
    assert r.returncode == 0 and "still running" in r.stdout and "unusable" in r.stdout


def test_get_logger_is_idempotent():
    log = mdl_logging.get_logger()
    assert mdl_logging.get_logger() is log and len(log.handlers) == len(mdl_logging.get_logger().handlers)


def test_write_failure_does_not_raise():
    """A closed pipe / full disk surfaces as a failing stream write; logging must swallow it."""

    class BrokenStream:
        def write(self, _):
            raise OSError("disk full")

        def flush(self):
            pass

    log = mdl_logging.get_logger()
    handler = logging.StreamHandler(BrokenStream())
    log.addHandler(handler)
    try:
        log.warning("must not raise")
    finally:
        log.removeHandler(handler)
