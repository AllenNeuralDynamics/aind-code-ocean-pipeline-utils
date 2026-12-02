"""Process-boundary failure artifacts and bounded exception presentation."""

from __future__ import annotations

import io
import json
import sys
import traceback
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any, cast
from urllib.parse import quote

from .io import atomic_json_write, atomic_write_text


def _error_context(branch: list[BaseException]) -> list[dict[str, Any]]:
    """Retain declared scopes as evidence without treating them as failing paths."""
    from aind_diagnostics import safe_value

    contexts = []
    for error in branch:
        annotations = getattr(error, "diagnostic_context", ())
        if not isinstance(annotations, (tuple, list)):
            continue
        for context in annotations:
            if not isinstance(context, dict):
                continue
            try:
                copied = json.loads(json.dumps(safe_value(context)))
            except (TypeError, ValueError, RecursionError):
                continue
            if copied not in contexts:
                contexts.append(copied)
    return contexts


def _exception_branches(exc: BaseException) -> Iterator[list[BaseException]]:
    """Visit every group branch, honoring explicit causes and context suppression."""
    pending: list[tuple[BaseException, list[BaseException]]] = [(exc, [])]
    while pending:
        current, parents = pending.pop()
        if any(current is parent for parent in parents):
            yield parents
            continue
        branch = [*parents, current]
        cause = current.__cause__ or (None if current.__suppress_context__ else current.__context__)
        children = list(current.exceptions) if isinstance(current, BaseExceptionGroup) else []
        if cause is not None:
            children.append(cause)
        if children:
            pending.extend((child, branch) for child in reversed(children))
        else:
            yield branch


def exception_report(exc: BaseException, *, classify_files: bool = True) -> dict[str, Any] | None:
    """Retain structured diagnoses from every concurrent failure, including unknown siblings."""
    from aind_diagnostics import DiagnosticReport, file_diagnostic, validate_report

    reports = []
    unknown = []
    for branch in _exception_branches(exc):
        for current in branch:
            report = getattr(current, "diagnostic_report", None)
            if report is None:
                continue
            try:
                checked = validate_report(report)
                if checked["diagnostics"] or checked["summary"]:
                    reports.append(checked)
                    break
            except (ValueError, TypeError, KeyError, RecursionError):
                pass
        else:
            error = branch[-1]
            diagnostic = file_diagnostic(error) if classify_files and isinstance(error, Exception) else None
            if diagnostic is not None:
                if contexts := _error_context(branch):
                    diagnostic = diagnostic.updated(observed={**diagnostic.observed, "context": contexts})
                reports.append(DiagnosticReport(diagnostics=(diagnostic,)).to_dict())
            else:
                unknown.append(error)
    if not reports:
        return None
    for error in unknown:
        reports.append(unexpected_report("processing", None, exception_chain(error)))
    if all(report == reports[0] for report in reports):
        return reports[0]
    from aind_diagnostics import Diagnostic

    diagnostics = {item["id"]: Diagnostic.model_validate(item) for report in reports for item in report["diagnostics"]}
    # Keep producer summaries too: legacy reports may contain only a summary.
    return DiagnosticReport(
        diagnostics=tuple(diagnostics.values()),
        summary="\n\n".join(dict.fromkeys(report["summary"] for report in reports if report["summary"])),
        facts={"exception_reports": [report["facts"] for report in reports]},
    ).to_dict()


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
    """Keep group members, explicit causes and unsuppressed implicit context."""
    chain = []
    seen = set()
    for branch in _exception_branches(exc):
        for current in branch:
            if id(current) not in seen:
                seen.add(id(current))
                chain.append({"type": type(current).__name__, "message": safe_text(str(current))})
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
        leaves = [
            {"type": type(branch[-1]).__name__, "message": safe_text(str(branch[-1]))}
            for branch in _exception_branches(exc)
        ]
        report = unexpected_report(stage, unit, chain, causes=leaves or None)
    contexts = _error_context([error for branch in _exception_branches(exc) for error in branch])
    if contexts:
        failure["context"] = contexts
    failure["diagnostic_summary"] = {k: v for k, v in report.items() if k != "diagnostics"}
    failure["diagnostic_report_file"] = (folder / "report.json").as_posix()
    # Large domain facts stay in the full report; the header must fit readers'
    # fixed 64 KiB budget even after JSON escaping and multibyte encoding.
    if len(json.dumps(failure, indent=2, sort_keys=True).encode()) > 60 * 1024:
        if failure.pop("context", None) is not None:
            failure["context_omitted"] = True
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
    if exception_report(exc, classify_files=False) is not None:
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


def unexpected_report(
    stage: str,
    unit: str | None,
    chain: list[dict[str, str]],
    *,
    causes: list[dict[str, str]] | None = None,
) -> dict[str, Any]:
    """Retain the underlying exception without assigning blame to input or code."""
    from aind_diagnostics import Diagnostic, DiagnosticReport

    causes = causes or [chain[-1]]
    message = f"An unexpected error stopped the {stage} stage."
    action = (
        "Inspect the full traceback. If you need help, include this report and "
        "the computation link in your project's issue tracker."
    )
    diagnostic = Diagnostic(
        code="execution.unexpected_exception",
        message=message,
        expected="The processing stage completes without an unhandled exception.",
        observed={
            "exception_type": causes[0]["type"],
            "detail": causes[0]["message"],
            "underlying_errors": [{"type": cause["type"], "message": cause["message"]} for cause in causes],
        },
        next_step=action,
        subject={"stage": stage, "unit": unit},
        outcome="unknown",
    )
    details = "\n".join(f"Underlying error: {cause['type']}: {cause['message']}" for cause in causes)
    summary = f"{message}\n{details}\nNext step: {action}"
    return DiagnosticReport(diagnostics=(diagnostic,), summary=safe_text(summary)[:12000]).to_dict()
