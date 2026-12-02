import json

import pytest
from aind_diagnostics import Diagnostic, DiagnosticError, DiagnosticReport, error_context

from aind_code_ocean_pipeline_utils.failure_reporting import (
    diagnostic_path,
    exception_chain,
    exception_report,
    print_failure,
    save_failure,
)


def report(**changes):
    entry = Diagnostic(
        code="test.missing",
        message="The input is missing.",
        expected="A readable input.",
        observed={"available": []},
        next_step="Check the input.",
    )
    return DiagnosticReport(diagnostics=(entry,), **changes)


def test_expected_failure_keeps_report_and_full_traceback(tmp_path, capsys):
    original = report(facts={"inputs_checked": 4})
    try:
        raise DiagnosticError(original)
    except DiagnosticError as exc:
        saved = save_failure(exc, tmp_path, "ephys", "session__ProbeA")
        print_failure(exc)
    assert json.loads((tmp_path / saved["diagnostic_report_file"]).read_text()) == original.to_dict()
    assert "DiagnosticError" in (tmp_path / saved["traceback_file"]).read_text()
    assert "saved in diagnostics" in capsys.readouterr().err


def test_unexpected_error_preserves_underlying_cause_and_redacts(tmp_path, capsys):
    try:
        try:
            raise PermissionError("AccessDenied https://host/object?token=secret")
        except PermissionError as cause:
            raise RuntimeError("Discovery failed") from cause
    except RuntimeError as exc:
        saved = save_failure(exc, tmp_path, "discover")
        print_failure(exc)
    assert saved["causes"][-1]["type"] == "PermissionError"
    text = (tmp_path / saved["traceback_file"]).read_text()
    assert "direct cause" in text
    assert "AccessDenied" in text
    assert "secret" not in text + capsys.readouterr().err + json.dumps(saved)


def test_write_failure_does_not_mask_original(tmp_path, capsys):
    path = tmp_path / "file"
    path.write_text("occupied")
    saved = save_failure(ValueError("original"), path, "test")
    assert saved["error"] == "ValueError: original"
    assert "Could not save diagnostics" in capsys.readouterr().err


def test_namespace_prevents_collect_collisions_and_escape():
    assert diagnostic_path("ephys", "a") != diagnostic_path("ephys", "b")
    assert ".." not in diagnostic_path("ephys", "../../escape").parts
    for stage in ("", ".", ".."):
        with pytest.raises(ValueError):
            diagnostic_path(stage)


def test_enrichment_is_explicit_and_best_effort(tmp_path):
    original, enriched = report(), report(facts={"progress": 4})
    saved = save_failure(DiagnosticError(original), tmp_path, "test", report_provider=lambda _root: enriched.to_dict())
    assert saved["diagnostic_summary"]["facts"] == {"progress": 4}

    def invalid(_root):
        raise ValueError("malformed saved evidence")

    saved = save_failure(DiagnosticError(original), tmp_path, "test", report_provider=invalid)
    assert saved["diagnostic_summary"]["facts"] == {}


def test_bad_attached_report_does_not_hide_original_or_cause(tmp_path):
    cause = DiagnosticError(report())
    exc = RuntimeError("outer")
    exc.__cause__ = cause
    exc.diagnostic_report = {"schema_version": "bad"}
    assert exception_report(exc) == cause.diagnostic_report


def test_large_facts_keep_small_header_and_full_evidence(tmp_path):
    original = report(facts={"large": "x" * 100000})
    saved = save_failure(DiagnosticError(original), tmp_path, "test")
    folder = tmp_path / diagnostic_path("test")
    assert (folder / "failure.json").stat().st_size < 65536
    assert json.loads((folder / "report.json").read_text())["facts"] == original.facts
    assert saved["diagnostic_summary"]["facts"] == {}


def test_escaped_unicode_also_fits_header_budget(tmp_path):
    original = report(summary="\U0001f600" * 16000)
    saved = save_failure(DiagnosticError(original), tmp_path, "test")
    folder = tmp_path / diagnostic_path("test")
    assert (folder / "failure.json").stat().st_size < 65536
    assert json.loads((folder / "report.json").read_text())["summary"] == original.summary
    assert saved["diagnostic_summary"]["summary"]


def test_nested_group_exposes_every_underlying_error_and_redacts(tmp_path):
    exc = ExceptionGroup(
        "concurrent tasks",
        [
            FileNotFoundError(2, "No such file", "/data/histology/processing.json"),
            ExceptionGroup("nested", [PermissionError("https://host/file?token=secret")]),
        ],
    )
    saved = save_failure(exc, tmp_path, "histology")
    summary = saved["diagnostic_summary"]["summary"]
    assert "FileNotFoundError" in summary and "/data/histology/processing.json" in summary
    assert "PermissionError" in summary
    assert "secret" not in json.dumps(saved)
    full = json.loads((tmp_path / saved["diagnostic_report_file"]).read_text())
    assert {d["code"] for d in full["diagnostics"]} == {"files.missing", "files.permission_denied"}
    assert all(d["outcome"] == "unknown" for d in full["diagnostics"])


def test_boundary_does_not_label_output_failure_as_missing_input(tmp_path):
    exc = FileNotFoundError(2, "missing output directory", "/results/probe/output.npy")
    saved = save_failure(exc, tmp_path, "ephys")
    report = json.loads((tmp_path / saved["diagnostic_report_file"]).read_text())
    diagnostic = report["diagnostics"][0]
    assert diagnostic["code"] == "files.missing"
    assert diagnostic["outcome"] == "unknown"
    assert "producer" not in diagnostic["next_step"]


def test_context_is_retained_without_relabeling_a_different_failing_path(tmp_path):
    try:
        with error_context(path="/data/metadata.json", role="metadata reader"):
            raise PermissionError(13, "output denied", "/results/cache.npy")
    except PermissionError as exc:
        saved = save_failure(exc, tmp_path, "histology")
    report = json.loads((tmp_path / saved["diagnostic_report_file"]).read_text())
    diagnosis = report["diagnostics"][0]
    assert diagnosis["subject"]["path"] == "/results/cache.npy"
    assert diagnosis["observed"]["context"] == [{"path": "/data/metadata.json", "role": "metadata reader"}]
    assert "operation" not in diagnosis["observed"]
    assert saved["context"] == diagnosis["observed"]["context"]


def test_context_preserves_producer_report_and_header_budget(tmp_path):
    original = report(facts={"exception_context": "producer fact"})
    try:
        with error_context(path="a.json", detail="x" * 100000):
            raise DiagnosticError(original)
    except DiagnosticError as exc:
        saved = save_failure(exc, tmp_path, "test")
    assert saved["context_omitted"] is True
    assert (tmp_path / diagnostic_path("test") / "failure.json").stat().st_size < 65536
    assert json.loads((tmp_path / saved["diagnostic_report_file"]).read_text()) == original.to_dict()


def test_group_preserves_structured_reports_and_unknown_siblings(tmp_path):
    first = report(facts={"rows": 4})
    second = report(summary="Another input is missing.", facts={"rows": 8})
    exc = ExceptionGroup(
        "tasks",
        [
            DiagnosticError(first),
            ExceptionGroup("nested", [DiagnosticError(second), ValueError("unrecognized format")]),
        ],
    )
    saved = save_failure(exc, tmp_path, "histology")
    summary = saved["diagnostic_summary"]["summary"]
    assert first.summary in summary and second.summary in summary
    assert "ValueError: unrecognized format" in summary
    full = json.loads((tmp_path / saved["diagnostic_report_file"]).read_text())
    assert {d["code"] for d in full["diagnostics"]} == {"test.missing", "execution.unexpected_exception"}
    assert {f["rows"] for f in full["facts"]["exception_reports"] if "rows" in f} == {4, 8}


def test_single_structured_group_member_retains_original_report(tmp_path):
    original = report(facts={"rows": 36})
    exc = ExceptionGroup("asyncio tasks", [DiagnosticError(original)])
    saved = save_failure(exc, tmp_path, "histology")
    assert exception_report(exc) == original.to_dict()
    assert saved["diagnostic_summary"]["facts"] == {"rows": 36}


def test_group_honors_suppressed_context_and_cyclic_causes(tmp_path):
    hidden = ValueError("hidden context")
    leaf = FileNotFoundError("missing processing.json")
    leaf.__context__ = hidden
    leaf.__suppress_context__ = True
    exc = ExceptionGroup("tasks", [leaf])
    assert "hidden context" not in json.dumps(exception_chain(exc))
    cyclic = RuntimeError("cycle")
    cyclic.__cause__ = cyclic
    saved = save_failure(cyclic, tmp_path, "test")
    assert "cycle" in saved["diagnostic_summary"]["summary"]
