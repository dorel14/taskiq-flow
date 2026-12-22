# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

<!-- version list -->

## v2.0.0 (2026-12-22)

### Bug Fixes

- **deps**: Make the api extra self-sufficient
  ([#60](https://github.com/dorel14/taskiq-flow/pull/60),
  [`936ea18`](https://github.com/dorel14/taskiq-flow/commit/936ea187fa2e9fbc1b6315aa35f7177229982944))

### Documentation

- Auto-update llms context files
  ([`15aba00`](https://github.com/dorel14/taskiq-flow/commit/15aba00ac239e840d5f615a67412d7a39442496d))

- Auto-update llms context files
  ([`002eeb3`](https://github.com/dorel14/taskiq-flow/commit/002eeb36f4540c46eabef56b10fd48f576c4ecc2))

- Auto-update llms context files
  ([`76bb44d`](https://github.com/dorel14/taskiq-flow/commit/76bb44d2c2a04eb9307e5c29950afd6c0eb90fbf))

### Features

- Slim core dependencies down to taskiq and pydantic
  ([#58](https://github.com/dorel14/taskiq-flow/pull/58),
  [`eddf059`](https://github.com/dorel14/taskiq-flow/commit/eddf05936c2ea21ed893107d3bc1a52c460930c4))

### Breaking Changes

- `pip install taskiq-flow` now only installs taskiq and pydantic. Install the matching extra (api,
  viz, redis, storage, metrics, resources) or `taskiq-flow[all]`.


## v1.5.0 (2026-12-22)

### Bug Fixes

- **examples**: Make the NiceGUI demo start its server
  ([`e0251ad`](https://github.com/dorel14/taskiq-flow/commit/e0251ad4888f1e708fb532364f3025556beae63d))

- **visualization**: Build valid Mermaid ids from module:func task names
  ([`9c38862`](https://github.com/dorel14/taskiq-flow/commit/9c38862ba8548d329b753961ec069266d19a62a1))

### Continuous Integration

- **release**: Publish to PyPI with trusted publishing instead of an API token
  ([`100d64b`](https://github.com/dorel14/taskiq-flow/commit/100d64b7a5d4b8fca6d30af9f448aa4179af6a77))

### Documentation

- Auto-update llms context files
  ([`98c985c`](https://github.com/dorel14/taskiq-flow/commit/98c985c4224dac734e4c319757ad7c782c9d20d8))

- Auto-update llms context files
  ([`5d8f4e4`](https://github.com/dorel14/taskiq-flow/commit/5d8f4e481b95a8e4f9221af24100d4f24b1159a2))

- Show the live NiceGUI DAG view in the README and the demo page
  ([`c162d34`](https://github.com/dorel14/taskiq-flow/commit/c162d341324b06c2ffded04d006c697e41979313))

- **examples**: Live NiceGUI demo with a simulated e-commerce pipeline
  ([`f4dfa72`](https://github.com/dorel14/taskiq-flow/commit/f4dfa7285dca942f83d9b2dd54f75106bdfa07b3))

### Features

- **nicegui**: Readable live DAG view
  ([`a4c9c2b`](https://github.com/dorel14/taskiq-flow/commit/a4c9c2b7c27ce4150d87c750b258c7b59e082e93))


## v1.4.0 (2026-12-22)

### Bug Fixes

- **engine**: Keep the failed task FAILED under fail_fast so the error names it
  ([`c189406`](https://github.com/dorel14/taskiq-flow/commit/c189406339b2b97a9739234832367fee4e7bbee3))

- **nicegui**: Import MermaidGenerator from taskiq_flow.visualization
  ([`1b5409e`](https://github.com/dorel14/taskiq-flow/commit/1b5409e790c2f7a1542b654badfeead37ee53542))

- **nicegui**: Recolour the ECharts graph on status changes, export STATUS_STYLES
  ([`bc61329`](https://github.com/dorel14/taskiq-flow/commit/bc613297e68c9e1c8680c81d2b56873879801ecd))

### Build System

- Require Python 3.11+
  ([`95bfc61`](https://github.com/dorel14/taskiq-flow/commit/95bfc61d76bb60c15e4d253b8dda27a1549262b5))

### Code Style

- Apply Python 3.11 pyupgrade fixes (datetime.UTC, typing.Self)
  ([`f7d0fc4`](https://github.com/dorel14/taskiq-flow/commit/f7d0fc42db76337ff670748bca479a94b54d9df8))

### Documentation

- Auto-update llms context files
  ([`bce6915`](https://github.com/dorel14/taskiq-flow/commit/bce6915b9add3f09bd98be098b27a29ab88cf3c4))

- Auto-update llms context files
  ([`96b5dc9`](https://github.com/dorel14/taskiq-flow/commit/96b5dc997fffaaab0d274a6530f002523197ecf3))

- Auto-update llms context files
  ([`6ba8aa2`](https://github.com/dorel14/taskiq-flow/commit/6ba8aa2ec647abd545a35af7e24b70cfef421074))

- Auto-update llms context files
  ([`18aaca6`](https://github.com/dorel14/taskiq-flow/commit/18aaca64d9a926f91866622e96f51270dc32e608))

- **nicegui**: DAGViewer is no longer a placeholder
  ([`0a31ebd`](https://github.com/dorel14/taskiq-flow/commit/0a31ebdee953ca7de9ba3fbb9ad7ffd922539221))

### Features

- **nicegui**: Implement DAGViewer, LiveDAGPreview and view_dag
  ([`7e4cb65`](https://github.com/dorel14/taskiq-flow/commit/7e4cb65e48d3744b4d12a2e47169e060e421c783))

- **pipeline**: Enforce with_options(retries=, timeout=) in DataflowPipeline
  ([`cdbde65`](https://github.com/dorel14/taskiq-flow/commit/cdbde653382d6ed697142a84b010d928650a9c84))

### Refactoring

- **nicegui**: Name the ECharts graph render_graph(), keep render_with_cytoscape() as alias
  ([`a353c50`](https://github.com/dorel14/taskiq-flow/commit/a353c508feb0754498abbd26164e764bdcc8e85b))


## v1.3.1 (2026-12-22)

### Bug Fixes

- **deps**: Declare psutil, imported by the execution engine
  ([`2de12f0`](https://github.com/dorel14/taskiq-flow/commit/2de12f017a28df7ecf8f29a4e68b84893122c644))

### Build System

- Relock after merging develop
  ([`5189a55`](https://github.com/dorel14/taskiq-flow/commit/5189a554b61dc4ed9d907a4e79a34b9b9f605b13))

### Continuous Integration

- **test**: Run macOS tests nightly instead of on every pull request
  ([`d04eedf`](https://github.com/dorel14/taskiq-flow/commit/d04eedfc4ebe4670e21f0f34bc19cf0b96552f4d))

### Documentation

- Auto-update llms context files
  ([`29aa34e`](https://github.com/dorel14/taskiq-flow/commit/29aa34e256ed4bcfff3017cac57fe80e797d80bb))


## v1.3.0 (2026-12-22)


## [1.0.2] - 2026-05-10

### Added

- Complete French documentation for all dataflow components (DataNode, DAG, DataCache, DataflowRegistry)
- French dataflow guide with examples and API references
- Detailed error handling documentation for dataflow pipelines (deadlock, missing inputs, circular dependencies)
- Performance tips section in dataflow guide
- **HTTP Streaming Transport** (`HTTPStreamTransport`, `EventQueue`, `get_http_stream_transport()`) — SSE endpoint with Prometheus metrics
- **WebSocket auth fix** — requires auth message before subscribe, proper token validation via `AuthProvider.verify()`
- **MetricsMiddleware integration** — `MetricsCollector` now tracks WebSocket subscribe/broadcast events and pipeline step execution
- TransportMiddleware now supports `http_stream` and `redis_pubsub` types
- `PipelineMiddleware` integrates `MetricsCollector` for step/task tracking

### Changed

- Updated module docstrings from 0.3.2/0.4.5 to 1.0.2
- Improved dataflow execution guide sections with dataflow-specific troubleshooting
- Enhanced Next Steps navigation across all guides for better discoverability
- WebSocket transport rewritten with proper auth flow + MetricsCollector
- Updated `taskiq_flow/transport/__init__.py` — new exports: `HTTPStreamTransport`, `EventQueue`, `get_http_stream_transport`
- Updated `taskiq_flow/metrics/collector.py` — added `step_started()` method, async-safe singleton
- Updated `taskiq_flow/integration/websocket/fastapi_ws.py` — fixed import to use `MetricsCollector` directly
- Removed spurious `type: ignore` comments across `redis_pubsub.py`, `storage.py`, `triggers.py`

### Fixed

- 63 ruff linting errors
- Type checking errors in scheduler module
- Test failures in tracking factory
- Missing exports for PipelineTrackingManager and LabelBasedScheduler

## [1.0.0] - 2026-05-07

### Added

- **Dataflow Guide** (EN + FR) — comprehensive documentation for DataflowPipeline, DAG, DataflowRegistry, decorators, and execution engine
- **Dataflow-specific examples** in `examples/dataflow_audio_pipeline.py` with sequential, parallel, map-reduce, and visualization examples
- **DAG visualization endpoints** in API: `/pipelines/{id}/dag`, `/pipelines/{id}/dag/dot`, `/pipelines/{id}/visualize`
- **WebSocket event streaming** for real-time pipeline monitoring
- **PipelineScheduler** with cron, interval, and one-off scheduling
- **Resource-aware parallelism** via `ResourceAwareExecutor` and `TaskResourceProfile`
- **Error handling modes**: `FAIL_FAST`, `CONTINUE_ON_ERROR`, `SKIP_FAILED`, `DEAD_LETTER`
- **Retry middleware** with exponential backoff, jitter, and max retry time
- **PipelineTrackingManager** with Redis, PostgreSQL, SQLite, and in-memory storage backends
- **Hook system** for lifecycle events (PipelineStart, StepStart, StepComplete, PipelineComplete, Error)
- **Middleware system** (`PipelineMiddleware`) for orchestration and monitoring
- **Map-reduce** operations with intelligent chunking and parallelism
- **Mermaid diagram generation** for pipeline visualization
- **Cytoscape.js export** for interactive web visualization
- **NetworkX integration** for advanced graph analysis

### Changed

- **Version bumped to 1.0.0** — stable API for production use
- Documentation restructured with new Dataflow Guide as primary reference
- All module docstrings updated to version 1.0.0
- Improved type annotations throughout the codebase
- Enhanced error messages with contextual information

### Fixed

- 63 ruff linting errors
- Type checking errors in scheduler module
- Test failures in tracking factory
- Missing exports for PipelineTrackingManager and LabelBasedScheduler

## [0.3.1]

### Added

- Comprehensive French module docstrings across all taskiq_flow modules
- Enhanced class and method docstrings for IDE autocomplete
- Improved documentation for Pipeline, DataflowPipeline, and Steps
- Enhanced decorator documentation (@pipeline_task, @pipeline_task_multi_output)
- Completed dataflow component documentation (DAG, DAGNode, DataNode, Registry)
- Enhanced tracking system documentation (PipelineTrackingManager, models, storage)
- Improved ExecutionEngine documentation
- Added detailed examples and Args/Returns sections throughout

### Changed

- Standardized all docstrings to French format with comprehensive details
- Improved type hint consistency across public APIs

## [0.3.2] - 2026-05-04

### Added

- Comprehensive French documentation for DataflowRegistry with detailed examples
- New example: `registry_discovery_example.py` demonstrating manual registry usage
- Enhanced docstrings for DAG, DAGNode, DataNode, and DataCache classes
- Added usage examples for all dataflow components
- Improved module-level documentation consistency

### Changed

- Standardized French docstrings across all dataflow modules
- Minor documentation formatting improvements

## [0.3.0] - 2026-05-03

### Added

- LabelBasedScheduler for lightweight, TaskIQ-native scheduling
- PipelineTrackingManager for execution tracking
- Redis storage backend for tracking
- PostgreSQL storage backend for tracking
- SQLite storage backend for tracking
- Memory storage backend for tracking
- WebSocket transport middleware for real-time events
- HTTP stream transport middleware (stub)
- Redis pub/sub transport middleware (stub)
- DAG visualization (JSON, DOT, NetworkX, ASCII)
- REST API for pipeline management and visualization
- Map-reduce with intelligent chunking
- Adaptive chunking strategies
- Progress callbacks
- Parameter sweep functionality
- Structured logging with pipeline context
- Hook system for event handling
- Granular retry system with exponential backoff
- Error handling modes (fail_fast, continue_on_error, skip_failed)
- Dead letter queue support
- Pipeline middleware system
- DataCache with automatic dependency injection
- Execution engine with parallel processing

### Changed

- Improved import organization
- Fixed type annotations throughout the codebase
- Enhanced error messages
- Updated documentation with comprehensive examples

### Fixed

- 63 ruff linting errors
- Type checking errors in scheduler module
- Test failures in tracking factory
- Missing exports for PipelineTrackingManager and LabelBasedScheduler

### Deprecated

- Nothing

### Removed

- Nothing

## [0.2.0] - 2026-04-15

### Added

- Initial release
- Pipeline execution engine
- DAG construction and validation
- Basic scheduling with APScheduler
- WebSocket event system
- Basic tracking system
- Map-reduce operations
- DataCache implementation

### Changed

- Migrated from taskiq-pipelines
- Improved API design
- Better error handling

### Fixed

- Various bugs from initial implementation

## [0.1.0] - 2026-03-01

### Added

- Initial prototype
- Basic pipeline functionality
- Simple scheduling
- Basic tracking

[1.0.2]: https://github.com/dorel14/taskiq-flow/compare/v1.0.1...v1.0.2
[1.0.1]: https://github.com/dorel14/taskiq-flow/compare/v1.0.0...v1.0.1
[1.0.0]: https://github.com/dorel14/taskiq-flow/compare/v0.3.1...v1.0.0
[0.3.1]: https://github.com/dorel14/taskiq-flow/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/dorel14/taskiq-flow/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/dorel14/taskiq-flow/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/dorel14/taskiq-flow/releases/tag/v0.1.0

---

> **International Documentation**: This project also provides documentation in [Français](CHANGELOG.fr.md).
