"""Application-owned console and JSON event logging with source and run context."""

from __future__ import annotations

import filecmp
import hashlib
import json
import logging
import os
import shutil
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from rich.console import Console

_MARKER = "_aind_pipeline_logging_handler"
_RICH_MARKER = "_aind_pipeline_utils_rich_handler"
_CONTEXT_KEYS = ("stage", "unit", "mouse_id", "run_id", "computation_id", "capsule_id")
_context: ContextVar[dict[str, str | None] | None] = ContextVar("aind_logging_context", default=None)


@contextmanager
def logging_context(**values: str | None) -> Iterator[None]:
    """Bind task context without leaking it into another async task or caller.

    Use :func:`submit_with_context` when carrying these overrides into a thread
    pool. Process-wide context passed to :func:`configure_logging` also applies
    to ordinary worker threads without copying a context.
    """
    _check_keys(values)
    token = _context.set({**(_context.get() or {}), **values})
    try:
        yield
    finally:
        _context.reset(token)


def _check_keys(values: Mapping[str, str | None]) -> None:
    """Reject misspelled correlation fields instead of silently losing context."""
    if unknown := set(values) - set(_CONTEXT_KEYS):
        raise ValueError(f"Unknown logging context fields: {sorted(unknown)}")


class _RunContext(logging.Filter):
    """Enrich records on handlers so descendant loggers receive the same fields."""

    def __init__(self, values: Mapping[str, str | None]) -> None:
        super().__init__()
        self.values = dict(values)

    def filter(self, record: logging.LogRecord) -> bool:
        """Keep source locations intact and fill missing correlation fields."""
        for key, value in {**self.values, **(_context.get() or {})}.items():
            if not hasattr(record, key):
                setattr(record, key, value)
        record.schema_version = "1.0.0"
        if not hasattr(record, "event"):
            record.event = "log"
        scope = " ".join(f"{key}={getattr(record, key)}" for key in ("stage", "unit") if getattr(record, key))
        if category := getattr(record, "category", None):
            scope = " ".join(part for part in (str(category).replace("_", " "), scope) if part)
        record.log_scope = f" [{scope}]" if scope else ""
        return True


class _ConsoleFormatter(logging.Formatter):
    """Redact URL queries after formatting messages and exception chains."""

    def format(self, record: logging.LogRecord) -> str:
        """Keep user-supplied paths literal and credentials out of captured logs."""
        from aind_diagnostics import safe_value

        text: str = safe_value(super().format(record))
        return text


def _json_serializer(value: object, **kwargs: Any) -> str:
    """Let python-json-logger normalize objects, then redact the JSON values."""
    from aind_diagnostics import safe_value

    normalized = json.loads(json.dumps(value, **kwargs))
    return json.dumps(safe_value(normalized), ensure_ascii=False, allow_nan=False)


def configure_logging(
    *,
    level: str | int = "INFO",
    events_path: Path | None = None,
    context: Mapping[str, str | None] | None = None,
    console: Console | None = None,
    logger: logging.Logger | None = None,
    replace_console: bool = False,
) -> Console:
    """Configure readable logs and optional JSONL events at an app entry point.

    Requires the ``[logging]`` extra. Both outputs respect *level* and include
    logger name, source location and run context. Each JSON line has a version,
    UTC timestamp, severity, event, message and the caller's extra fields.
    Messages and exception text redact URL query strings; callers must still
    omit other secrets. No locals or environment dumps are collected.

    Pass *events_path* explicitly: a fan-out worker must choose a path scoped
    to its stage and unit. Files append, including after reconfiguration.
    File-open failure warns on the console rather than stopping processing.

    Return the Console for sharing with Rich Progress/Live. Existing file and
    capture handlers are preserved; setting *replace_console* explicitly lets
    an application replace pre-existing console handlers. Repeated calls
    replace this helper's own handlers and close its files.
    """
    try:
        from aind_diagnostics import safe_value  # noqa: F401 -- check the complete extra before configuring
        from pythonjsonlogger.json import JsonFormatter
        from rich.console import Console as RichConsole
        from rich.logging import RichHandler
    except ImportError as exc:
        raise ImportError("Install aind-code-ocean-pipeline-utils[logging] to configure console and JSON logs") from exc

    numeric_level = _level_number(level)
    values: dict[str, str | None] = dict.fromkeys(_CONTEXT_KEYS)
    values.update(computation_id=os.environ.get("CO_COMPUTATION_ID"), capsule_id=os.environ.get("CO_CAPSULE_ID"))
    if context:
        _check_keys(context)
        values.update(context)
    target = logger if logger is not None else logging.getLogger()
    shared_console = console if console is not None else RichConsole(stderr=True, width=120)
    handler = RichHandler(
        console=shared_console,
        level=numeric_level,
        show_path=False,
        omit_repeated_times=False,
        log_time_format="%Y-%m-%d %H:%M:%S",
        markup=False,
        # Process-boundary Rich tracebacks are redacted separately. Here the
        # formatter redacts the complete standard traceback before rendering.
        rich_tracebacks=False,
    )
    handler.setFormatter(_ConsoleFormatter("%(name)s (%(filename)s:%(lineno)d)%(log_scope)s %(message)s"))
    setattr(handler, _RICH_MARKER, True)
    handlers: list[logging.Handler] = [handler]
    file_error = None
    if events_path is not None:
        try:
            handlers.append(_events_handler(events_path, numeric_level, JsonFormatter))
        except OSError as exc:
            file_error = exc
    for previous in list(target.handlers):
        owned = getattr(previous, _MARKER, False)
        is_console = isinstance(previous, logging.StreamHandler) and not isinstance(previous, logging.FileHandler)
        if owned or (replace_console and is_console):
            target.removeHandler(previous)
            previous.close()
    for installed in handlers:
        setattr(installed, _MARKER, True)
        installed.addFilter(_RunContext(values))
        target.addHandler(installed)
    target.setLevel(numeric_level)
    if file_error:
        target.warning(
            "Could not open JSON event log %s: %s", events_path, file_error, extra={"event": "logging.unavailable"}
        )
    return shared_console


def _level_number(level: str | int) -> int:
    """Accept standard logging names and numeric levels with a clear error."""
    if isinstance(level, int):
        return level
    try:
        return logging.getLevelNamesMapping()[level.upper()]
    except KeyError as exc:
        raise ValueError(f"Unknown log level {level!r}; use DEBUG, INFO, WARNING, ERROR or CRITICAL") from exc


def set_log_level(level: str | int, *, logger: logging.Logger | None = None) -> None:
    """Apply a parsed verbosity setting to this helper's handlers only.

    Applications can configure logging before parsing their CLI, then apply its
    chosen level without reopening files or replacing third-party handlers.
    """
    numeric_level = _level_number(level)
    target = logger if logger is not None else logging.getLogger()
    target.setLevel(numeric_level)
    for handler in target.handlers:
        if getattr(handler, _MARKER, False):
            handler.setLevel(numeric_level)


def collect_event_logs(source_roots: Iterable[Path], destination: Path) -> list[Path]:
    """Retain namespaced event trees before captured worker assets are deleted.

    Callers supply diagnostic directories from explicitly selected inputs and
    a separate writable destination. Missing trees support older workers.
    Identical duplicates are skipped; conflicting files retain both versions
    with a content-hash suffix. Copies stream to disk without loading whole logs.
    Source paths must stay within their supplied tree. IO failures warn without
    changing processing success.
    """
    sources = list(source_roots)
    target_root = destination.resolve()
    for source in sources:
        if target_root.is_relative_to(source.resolve()):
            raise ValueError("The event-log destination must be separate from the source trees")
    written = []
    log = logging.getLogger(__name__)
    for source in sources:
        try:
            for path in source.rglob("events*.jsonl"):
                if not path.is_file() or not path.resolve().is_relative_to(source.resolve()):
                    continue
                target = destination / path.relative_to(source)
                if target.exists():
                    if filecmp.cmp(path, target, shallow=False):
                        continue
                    with path.open("rb") as stream:
                        digest = hashlib.file_digest(stream, "sha256").hexdigest()[:12]
                    target = target.with_name(f"{target.stem}-{digest}{target.suffix}")
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(path, target)
                written.append(target)
        except OSError as exc:
            log.warning(
                "Could not retain event logs from %s: %s", source, exc, extra={"event": "logging.collect_failed"}
            )
    return written


def _events_handler(path: Path, level: int, formatter_type: Any) -> logging.FileHandler:
    """Keep the JSON formatter optional until an application asks for logging."""
    formatter = formatter_type(
        "%(levelname)s %(name)s %(module)s %(pathname)s %(lineno)d %(funcName)s %(message)s",
        rename_fields={
            "levelname": "severity",
            "name": "logger",
            "pathname": "source_path",
            "lineno": "source_line",
            "funcName": "function",
            "exc_info": "exception",
        },
        timestamp=True,
        json_serializer=_json_serializer,
        json_default=str,
        reserved_attrs=[*logging.makeLogRecord({}).__dict__, "log_scope", "message", "asctime"],
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    handler = logging.FileHandler(path, mode="a", encoding="utf-8")
    handler.setLevel(level)
    handler.setFormatter(formatter)
    return handler
