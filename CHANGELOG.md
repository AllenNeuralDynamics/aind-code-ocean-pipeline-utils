# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).


### Feat

- re-export cli + provenance from top level; extend README
- **log**: add build_progress and make_progress_callback
- **provenance**: add capsule_commit and package_version
- **cli**: add parse_truthy for CO app-panel parameters
- re-export role_dispatch + diagnostics from top level; extend README
- **diagnostics**: add data-tree and memory reporters
- **role_dispatch**: add launcher/worker/aggregator skeleton
- re-export core API from top-level package
- **threading_utils**: add contextvars-preserving submit wrapper
- **log**: add rich-aware logging under [rich] extra
- **cache**: add input_fingerprint for cache keys
- **io**: add retry_on_oserror and atomic writes
- **process**: add graceful shutdown module

## v0.11.2 (2026-12-02)

### Fix

- retain exception context without inferring failing operations
- retain traceback presentation for unannotated file errors
- classify file failures through shared diagnostics

## v0.11.1 (2026-12-02)

### Fix

- preserve underlying errors in exception groups

## v0.11.0 (2026-12-02)

### Feat

- add source-aware console and JSON event logging

## v0.10.1 (2026-12-01)

### Fix

- remove speculative diagnostic dependency bounds

## v0.10.0 (2026-12-01)

### Feat

- add shared structured failure reporting (#12)

## v0.9.0 (2026-10-24)

### Feat

- add stage timings and machine facts for benchmarking capsule runs

## v0.8.1 (2026-10-15)

### Fix

- archive every explicit source, even one holding only a data description

## v0.8.0 (2026-10-15)

### Feat

- archive every input's metadata and choose the root by policy
- derive data descriptions from parents that do not validate

### Fix

- forward pre-v2 rig.json and session.json by default

## v0.7.1 (2026-09-29)

### Fix

- make check script exit nonzero when any step fails

## v0.7.0 (2026-09-29)

### Feat

- assemble processing.json from provenance records and upstream files

## v0.6.1 (2026-07-24)

### Fix

- never let a node be its own parent in provenance inference

## v0.6.0 (2026-07-24)

### Feat

- add read_data_description_fields for version-agnostic input reads

## v0.5.0 (2026-07-24)

### Feat

- schema-free provenance breadcrumbs; drop processing.json hot path

### Fix

- lazy-import aind-data-schema in metadata.py for the wheel smoke test

## v0.4.2 (2026-07-22)

### Fix

- publish to pypi

## v0.4.1 (2026-06-04)

### Perf

- **step**: lazy-import aind-data-schema so the metadata tax is near-zero

## v0.4.0 (2026-06-03)

### Feat

- **step**: add capsule_step decorator for frictionless processing.json

## v0.3.0 (2026-06-03)

### Feat

- add optional metadata module for processing.json DAG assembly

## v0.2.0 (2026-04-23)

### Feat

- add file handler

## v0.1.0 (2026-04-21)

### Feat

- re-export cli + provenance from top level; extend README
- **log**: add build_progress and make_progress_callback
- **provenance**: add capsule_commit and package_version
- **cli**: add parse_truthy for CO app-panel parameters
- re-export role_dispatch + diagnostics from top level; extend README
- **diagnostics**: add data-tree and memory reporters
- **role_dispatch**: add launcher/worker/aggregator skeleton
- re-export core API from top-level package
- **threading_utils**: add contextvars-preserving submit wrapper
- **log**: add rich-aware logging under [rich] extra
- **cache**: add input_fingerprint for cache keys
- **io**: add retry_on_oserror and atomic writes
- **process**: add graceful shutdown module
