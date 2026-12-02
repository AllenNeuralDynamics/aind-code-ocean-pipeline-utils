"""Exercise the actual logging pipeline, structured records and Rich capture."""

from __future__ import annotations

import asyncio
import io
import json
import logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path
from uuid import uuid4

import pytest
from rich.console import Console

from aind_code_ocean_pipeline_utils.log_config import (
    collect_event_logs,
    configure_logging,
    logging_context,
    set_log_level,
)
from aind_code_ocean_pipeline_utils.threading_utils import submit_with_context


@pytest.fixture
def outputs(tmp_path):
    log = logging.getLogger(f"test.application.{uuid4().hex}")
    log.propagate = False
    stream = io.StringIO()
    console = Console(file=stream, width=200, color_system=None)
    path = tmp_path / "diagnostics/ephys/unit-session__ProbeA/events.jsonl"
    yield log, console, stream, path
    for handler in list(log.handlers):
        log.removeHandler(handler)
        handler.close()


def records(path):
    return [json.loads(line) for line in path.read_text().splitlines()]


def test_console_and_json_include_real_source_context_and_extra_fields(outputs, monkeypatch):
    log, console, stream, path = outputs
    monkeypatch.setenv("CO_COMPUTATION_ID", "computation-id")
    monkeypatch.setenv("CO_CAPSULE_ID", "capsule-id")
    assert (
        configure_logging(
            logger=log, console=console, events_path=path, context={"stage": "ephys", "unit": "session__ProbeA"}
        )
        is console
    )
    log.getChild("worker").info(
        "Loaded %d inputs", 3, extra={"event": "inputs.loaded", "inputs": ["one", "two", "three"]}
    )
    (entry,) = records(path)
    assert entry["schema_version"] == "1.0.0"
    assert entry["severity"] == "INFO"
    assert entry["logger"] == log.name + ".worker"
    assert entry["module"] == "test_log_config"
    assert entry["source_path"] == __file__
    assert entry["source_line"] > 0
    assert entry["function"] == "test_console_and_json_include_real_source_context_and_extra_fields"
    assert datetime.fromisoformat(entry["timestamp"]).utcoffset().total_seconds() == 0
    assert entry["message"] == "Loaded 3 inputs"
    assert entry["event"] == "inputs.loaded"
    assert entry["inputs"] == ["one", "two", "three"]
    assert entry["computation_id"] == "computation-id"
    assert entry["capsule_id"] == "capsule-id"
    assert entry["stage"] == "ephys"
    assert entry["unit"] == "session__ProbeA"
    text = stream.getvalue()
    assert log.name + ".worker" in text
    assert f"test_log_config.py:{entry['source_line']}" in text
    assert "stage=ephys unit=session__ProbeA" in text
    assert "Loaded 3 inputs" in text


@pytest.mark.parametrize("level,expected", [("debug", 4), ("INFO", 3), ("WARNING", 2), ("ERROR", 1)])
def test_verbosity_applies_to_both_handlers(outputs, level, expected):
    log, console, stream, path = outputs
    configure_logging(logger=log, console=console, events_path=path, level=level)
    for severity in (logging.DEBUG, logging.INFO, logging.WARNING, logging.ERROR):
        log.log(severity, "Event %s", severity)
    assert len(records(path)) == expected
    assert stream.getvalue().count("Event ") == expected


def test_nested_values_and_exceptions_are_redacted_without_parsing_markup(outputs):
    log, console, stream, path = outputs
    configure_logging(logger=log, console=console, events_path=path)
    try:
        raise ValueError("https://example.org/input?token=secret")
    except ValueError:
        log.exception(
            "Cannot read [red] https://example.org/input?token=secret",
            extra={
                "evidence": {
                    "url": "https://example.org/input?token=secret",
                    "path": Path("local"),
                    "value": float("nan"),
                }
            },
        )
    (entry,) = records(path)
    assert "token=secret" not in path.read_text()
    assert "token=secret" not in stream.getvalue()
    assert "[red]" in stream.getvalue()
    assert "ValueError" in entry["exception"]
    assert entry["evidence"] == {"url": "https://example.org/input?[redacted]", "path": "local", "value": "nan"}


def test_reconfiguration_closes_own_files_without_duplicates_or_lost_events(outputs):
    log, console, stream, path = outputs
    sentinel = logging.NullHandler()
    log.addHandler(sentinel)
    configure_logging(logger=log, console=console, events_path=path)
    previous_file = next(h for h in log.handlers if isinstance(h, logging.FileHandler))
    log.info("before")
    configure_logging(logger=log, console=console, events_path=path)
    log.info("after")
    assert sentinel in log.handlers
    assert previous_file.stream is None
    assert [r["message"] for r in records(path)] == ["before", "after"]
    assert stream.getvalue().count("before") == stream.getvalue().count("after") == 1


def test_explicit_console_replacement_preserves_external_file_handlers(outputs, tmp_path):
    log, console, _, path = outputs
    old_console = logging.StreamHandler(io.StringIO())
    external_file = logging.FileHandler(tmp_path / "external.log")
    log.addHandler(old_console)
    log.addHandler(external_file)
    configure_logging(logger=log, console=console, events_path=path, replace_console=True)
    assert old_console not in log.handlers
    assert external_file in log.handlers


def test_async_scopes_do_not_leak_into_each_other_or_later_events(outputs):
    log, console, _, path = outputs
    configure_logging(logger=log, console=console, events_path=path, context={"stage": "trigger"})

    async def worker(unit):
        with logging_context(unit=unit):
            await asyncio.sleep(0)
            log.info("task %s", unit)

    async def run():
        await asyncio.gather(worker("A"), worker("B"))

    asyncio.run(run())
    log.info("outside")
    assert [(r["message"], r["unit"]) for r in records(path)] == [("task A", "A"), ("task B", "B"), ("outside", None)]


def test_process_context_covers_threads_and_explicit_context_can_be_copied(outputs):
    log, console, _, path = outputs
    configure_logging(logger=log, console=console, events_path=path, context={"stage": "ephys", "unit": "base"})
    with ThreadPoolExecutor(max_workers=1) as pool:
        pool.submit(log.info, "ordinary thread").result()
        with logging_context(unit="override"):
            submit_with_context(pool, log.info, "copied thread").result()
    assert [(r["stage"], r["unit"]) for r in records(path)] == [("ephys", "base"), ("ephys", "override")]


def test_unwritable_json_file_does_not_disable_console_logging(outputs, tmp_path):
    log, console, stream, _ = outputs
    blocked = tmp_path / "file"
    blocked.write_text("not a directory")
    configure_logging(logger=log, console=console, events_path=blocked / "events.jsonl")
    log.info("still working")
    assert "Could not open JSON event log" in stream.getvalue()
    assert "still working" in stream.getvalue()


def test_invalid_levels_and_context_fail_before_installing_handlers(outputs):
    log, console, _, _ = outputs
    previous_handlers = list(log.handlers)
    with pytest.raises(ValueError, match="Unknown log level"):
        configure_logging(logger=log, console=console, level="VERBOSE")
    with pytest.raises(ValueError, match="Unknown logging context"):
        configure_logging(logger=log, console=console, context={"unt": "A"})
    with pytest.raises(ValueError, match="Unknown logging context"), logging_context(unt="A"):
        pass
    assert log.handlers == previous_handlers


def test_cli_verbosity_can_change_without_reopening_files_or_changing_external_handlers(outputs):
    log, console, stream, path = outputs
    external = logging.NullHandler(level=logging.CRITICAL)
    log.addHandler(external)
    configure_logging(logger=log, console=console, events_path=path)
    handlers = list(log.handlers)
    set_log_level(logging.DEBUG, logger=log)
    log.debug("debug details")
    set_log_level("WARNING", logger=log)
    log.info("hidden progress")
    log.warning("visible warning")
    assert log.handlers == handlers
    assert external.level == logging.CRITICAL
    assert [r["message"] for r in records(path)] == ["debug details", "visible warning"]
    assert "hidden progress" not in stream.getvalue()


def test_worker_logs_survive_collection_with_both_versions_of_conflicting_files(tmp_path):
    sources = [tmp_path / "worker-A", tmp_path / "worker-B", tmp_path / "legacy"]
    relative = Path("ephys/unit-session__ProbeA/events.jsonl")
    for source, message in zip(sources, ['{"message":"first"}\n', '{"message":"second"}\n'], strict=False):
        path = source / relative
        path.parent.mkdir(parents=True)
        path.write_text(message)
    destination = tmp_path / "packed"
    collected = collect_event_logs(sources, destination)
    assert len(collected) == 2
    assert {p.read_text() for p in collected} == {'{"message":"first"}\n', '{"message":"second"}\n'}
    for source in sources[:2]:
        import shutil

        shutil.rmtree(source)
    assert all(json.loads(p.read_text())["message"] for p in collected)


def test_identical_worker_logs_are_not_duplicated_and_symlinks_cannot_escape(tmp_path):
    source = tmp_path / "source"
    relative = Path("discover/run/events.jsonl")
    path = source / relative
    path.parent.mkdir(parents=True)
    path.write_text('{"message":"discovered"}\n')
    outside = tmp_path / "outside.jsonl"
    outside.write_text("private")
    (source / "events-escape.jsonl").symlink_to(outside)
    result = collect_event_logs([source, source], tmp_path / "packed")
    assert len(result) == 1
    assert result[0].read_text() == path.read_text()
    with pytest.raises(ValueError, match="separate"):
        collect_event_logs([source], source / "packed")
