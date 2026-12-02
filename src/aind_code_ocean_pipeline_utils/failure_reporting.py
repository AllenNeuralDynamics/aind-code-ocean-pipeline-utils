"""Process-boundary failure artifacts and bounded exception presentation."""

from __future__ import annotations

import io
import json
import sys
import traceback
from collections.abc import Callable
from pathlib import Path
from typing import Any, cast
from urllib.parse import quote

from .io import atomic_json_write, atomic_write_text


def exception_report(exc: BaseException) -> dict[str, Any] | None:
    """Find structured diagnoses without interpreting exception messages."""
    from aind_diagnostics import validate_report

    seen = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        report = getattr(current, "diagnostic_report", None)
        if report is not None:
            try:
                checked = validate_report(report)
                if checked["diagnostics"] or checked["summary"]:
                    return checked
            except (ValueError, TypeError, KeyError, RecursionError):
                pass
        current = current.__cause__ or (None if current.__suppress_context__ else current.__context__)
    return None


def safe_text(text: str) -> str:
    """Remove URL query credentials from diagnostics."""
    from aind_diagnostics import safe_value

    return cast(str, safe_value(text))


def diagnostic_path(stage: str, unit: str | None = None) -> Path:
    """Namespace every fan-out worker's diagnostics for Collect."""
    if not stage or stage in {".", ".."}:
        raise ValueError("A diagnostic stage must be a nonempty path segment")
    scope = "unit-" + quote(unit, safe="") if unit else "run"
    return Path("diagnostics") / quote(stage, safe="") / scope


def exception_chain(exc: BaseException) -> list[dict[str, str]]:
    """Keep explicit causes and unsuppressed implicit context."""
    chain = []
    seen = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        chain.append(
            {
                "type": type(current).__name__,
                "message": safe_text(str(current)),
            }
        )
        current = current.__cause__ or (None if current.__suppress_context__ else current.__context__)
    return chain


def save_failure(
    exc: BaseException,
    root: Path,
    stage: str,
    unit: str | None = None,
    *,
    report_provider: Callable[[Path], dict[str, Any] | None] | None = None,
) -> dict[str, Any]:
    """Save the full traceback without masking the original exception on IO failure."""
    from aind_diagnostics import validate_report

    folder = diagnostic_path(stage, unit)
    chain = exception_chain(exc)
    failure: dict[str, Any] = {
        "schema_version": 1,
        "stage": stage,
        "unit": unit,
        "error": f"{chain[0]['type']}: {chain[0]['message']}"[:12000],
        "causes": [
            {"type": item["type"], "message": item["message"][:2000]}
            for item in (chain if len(chain) <= 8 else chain[:4] + chain[-4:])
        ],
        "traceback_file": (folder / "traceback.txt").as_posix(),
    }
    report = exception_report(exc)
    if report is not None and report_provider is not None:
        try:
            enriched = report_provider(root)
            if enriched is not None:
                report = validate_report(enriched)
        except (ImportError, OSError, ValueError, KeyError, TypeError, RecursionError):
            pass
    if report is not None:
        failure["error"] = report["summary"]
    else:
        report = unexpected_report(stage, unit, chain)
    failure["diagnostic_summary"] = {k: v for k, v in report.items() if k != "diagnostics"}
    failure["diagnostic_report_file"] = (folder / "report.json").as_posix()
    # Large domain facts stay in the full report; the header must fit readers'
    # fixed 64 KiB budget even after JSON escaping and multibyte encoding.
    if len(json.dumps(failure, indent=2, sort_keys=True).encode()) > 60 * 1024:
        failure["diagnostic_summary"]["facts"] = {}
        failure["error"] = safe_text(str(failure["error"]))[:1000]
        failure["causes"] = [{"type": chain[-1]["type"][:100], "message": chain[-1]["message"][:1000]}]
        failure["diagnostic_summary"]["summary"] = report["summary"][:1500]
    try:
        destination = root / folder
        destination.mkdir(parents=True, exist_ok=True)
        with atomic_write_text(destination / "traceback.txt") as handle:
            handle.write(safe_text("".join(traceback.format_exception(exc))))
        if report is not None:
            atomic_json_write(destination / "report.json", report)
        atomic_json_write(destination / "failure.json", failure)
    except OSError:
        print(
            "Could not save diagnostics; original error follows.",
            file=sys.stderr,
        )
    return failure


def print_failure(exc: BaseException) -> None:
    """Render once, wrapping source with bounded context and no local variables."""
    if exception_report(exc) is not None:
        print(
            "Validation evidence and the full traceback are saved in diagnostics.",
            file=sys.stderr,
        )
        return
    from rich.console import Console
    from rich.traceback import Traceback

    buffer = io.StringIO()
    console = Console(file=buffer, width=100, color_system=None)
    console.print(
        Traceback.from_exception(
            type(exc),
            exc,
            exc.__traceback__,
            width=100,
            extra_lines=1,
            word_wrap=True,
            show_locals=False,
            max_frames=20,
        )
    )
    print(safe_text(buffer.getvalue()), file=sys.stderr, end="")


def unexpected_report(stage: str, unit: str | None, chain: list[dict[str, str]]) -> dict[str, Any]:
    """Retain the underlying exception without assigning blame to input or code."""
    from aind_diagnostics import Diagnostic, DiagnosticReport

    cause = chain[-1]
    message = f"An unexpected error stopped the {stage} stage."
    action = (
        "Inspect the full traceback. If you need help, include this report and "
        "the computation link in your project's issue tracker."
    )
    diagnostic = Diagnostic(
        code="execution.unexpected_exception",
        message=message,
        expected="The processing stage completes without an unhandled exception.",
        observed={"exception_type": cause["type"], "detail": cause["message"]},
        next_step=action,
        subject={"stage": stage, "unit": unit},
        outcome="unknown",
    )
    summary = f"{message}\nUnderlying error: {cause['type']}: {cause['message']}\nNext step: {action}"
    return DiagnosticReport(diagnostics=(diagnostic,), summary=safe_text(summary)[:12000]).to_dict()
