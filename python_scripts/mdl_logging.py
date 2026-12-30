"""Shared logging for the Node-RED scripts.

Lines keep the format the logs always had, one message per line:
    2026-12-30 02:00:01 INFO: 1087 records inserted.

What it adds over bare print():
  * a real timestamp per message (ETL_TIME was fixed at import, so a long run logged one time),
  * levels, filtered with LOG_LEVEL (default INFO),
  * every line is flushed at once, so a job piped to a file or Node-RED shows progress and loses
    nothing if it is killed,
  * secrets (Emby token, passwords) are scrubbed from any message,
  * multi-line messages and exceptions are folded onto one line, so the log stays grep-able,
  * an uncaught exception is logged as CRITICAL (with its traceback only at LOG_LEVEL=DEBUG) instead
    of vanishing into stderr,
  * a logging failure (closed pipe, full disk, unwritable file) never crashes a job,
  * optional size-capped file log: set LOG_FILE (rotates at LOG_MAX_BYTES, default 5 MB, keeps
    LOG_BACKUPS files, default 5).

Output goes to stdout, where Node-RED collects it. Scripts whose stdout is data (the dashboard
JSON) set MDL_LOG_STREAM=stderr before importing anything, so log lines can never corrupt it.
"""

import logging
import logging.handlers
import os
import re
import sys

LOGGER_NAME = "mdl"
LINE_FORMAT = "%(asctime)s %(levelname)s: %(message)s"
DATE_FORMAT = "%Y-%m-%d %H:%M:%S"

_SECRETS = (
    (re.compile(r"(X-Emby-Token=)[^&\s'\"]+", re.I), r"\1***"),
    (
        re.compile(r"((?:\bpw|password|passwd|pwd|token|api[_-]?key|secret)['\"]?\s*[:=]\s*['\"]?)[^&\s,'\"})]+", re.I),
        r"\1***",
    ),
)


def scrub(text: str) -> str:
    for pattern, replacement in _SECRETS:
        text = pattern.sub(replacement, text)
    for name in ("PG_PASSWORD", "EMBY_PASSWORD"):  # exact values, whatever the surrounding text looks like
        value = os.getenv(name)
        if value and len(value) >= 4:
            text = text.replace(value, "***")
    return text


class _OneLine(logging.Formatter):
    """Scrubs secrets and folds newlines; appends the traceback only at DEBUG."""

    def __init__(self, with_traceback: bool):
        super().__init__(LINE_FORMAT, DATE_FORMAT)
        self.with_traceback = with_traceback

    def format(self, record: logging.LogRecord) -> str:
        record.message = scrub(record.getMessage())
        text = self.formatTime(record, DATE_FORMAT) + f" {record.levelname}: " + record.message
        if record.exc_info:
            kind = record.exc_info[0].__name__
            text += f" [{kind}]"
            if self.with_traceback:
                text += " " + self.formatException(record.exc_info)
        return " | ".join(part.strip() for part in text.splitlines() if part.strip())


def _handle_uncaught(exc_type, exc, tb):
    if issubclass(exc_type, KeyboardInterrupt):
        sys.__excepthook__(exc_type, exc, tb)
        return
    logging.getLogger(LOGGER_NAME).critical("Uncaught %s: %s", exc_type.__name__, exc, exc_info=(exc_type, exc, tb))


def get_logger() -> logging.Logger:
    """The shared logger; configured on first use, the same object afterwards."""
    log = logging.getLogger(LOGGER_NAME)
    if log.handlers:
        return log

    logging.raiseExceptions = False  # a failing handler must not take the job down
    level = getattr(logging, os.getenv("LOG_LEVEL", "INFO").upper(), logging.INFO)
    log.setLevel(level)
    log.propagate = False
    formatter = _OneLine(with_traceback=level <= logging.DEBUG)

    stream = sys.stderr if os.getenv("MDL_LOG_STREAM", "stdout").lower() == "stderr" else sys.stdout
    console = logging.StreamHandler(stream)  # StreamHandler flushes after every record
    console.setFormatter(formatter)
    log.addHandler(console)

    path = os.getenv("LOG_FILE")
    if path:
        try:
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
            rotating = logging.handlers.RotatingFileHandler(
                path,
                maxBytes=int(os.getenv("LOG_MAX_BYTES", str(5 * 1024 * 1024))),
                backupCount=int(os.getenv("LOG_BACKUPS", "5")),
                encoding="utf-8",
            )
            rotating.setFormatter(formatter)
            log.addHandler(rotating)
        except Exception as e:  # keep running with console logging only
            log.warning("LOG_FILE %s unusable (%s); logging to console only", path, e)

    logging.captureWarnings(True)
    sys.excepthook = _handle_uncaught
    return log
