# Requirements Document

## Introduction

This document defines the requirements for an asynchronous batch evaluation engine built with Python and FastAPI. The system ingests a local file containing an array of prompt items, immediately returns a Job ID, then fans out execution across a bounded worker pool invoking live LLM inference endpoints. It handles upstream rate-limiting backpressure with exponential back-off and jitter, isolates individual failures, and aggregates results into structured reports retrievable via REST API. The system includes a lightweight web UI for interacting with the API and is designed for deployment on DigitalOcean infrastructure with CI/CD via GitHub Actions.

### Two-Phase Approach

- **Phase 1: Working POC (HLD + LLD)** — Full implementation including code/pseudocode, algorithms, function signatures, and detailed design. The POC delivers clean, service-separable components with complete implementation details for: batch ingestion, scatter-gather distribution, backpressure control, failure isolation, job tracking, result download, memory-efficient scaling, web UI, CI/CD pipeline, and deployment.
- **Phase 2: Extensions (HLD only)** — System diagrams, component architecture, and data models without detailed implementation code. Phase 2 covers: streaming persistence to DigitalOcean Spaces and webhook notifications for job completion callbacks.

## Glossary

- **Batch_Engine**: The core asynchronous processing system that orchestrates job lifecycle from ingestion through result aggregation.
- **Job**: A unit of work representing the processing of an entire batch file, identified by a unique Job ID.
- **Job_ID**: A unique identifier (UUID) returned immediately upon batch submission, used to track progress and retrieve results.
- **Prompt_Item**: A single record within the input batch file containing the data needed to invoke one inference call.
- **Worker_Pool**: A bounded set of concurrent async workers that execute inference calls in parallel.
- **Chunk**: A partition of the full prompt array assigned to a group of workers for parallel processing.
- **Inference_Endpoint**: An external LLM API endpoint (e.g., meta-llama-3-8b-instruct) invoked by workers to process prompt items.
- **Backpressure_Controller**: The subsystem responsible for detecting rate-limit responses (HTTP 429) and applying exponential back-off with jitter.
- **Result_Aggregator**: The component that collects individual worker responses and compiles them into a structured report.
- **Batch_File**: A local JSON file (e.g., sample_batch.json) containing an array of Prompt_Item records.
- **State_Store**: An in-memory or persistent store tracking job status, progress counters, and partial results.
- **Webhook_Notifier**: The subsystem that dispatches HTTP POST callbacks to registered URLs upon job completion (Phase 2).
- **Streaming_Persister**: The component that writes intermediate results to DigitalOcean Spaces for crash recovery (Phase 2).
- **Web_UI**: A lightweight browser-based interface served alongside the FastAPI backend for submitting jobs, viewing status, and downloading results.
- **CI_Pipeline**: The GitHub Actions workflow that runs tests, linting, and deploys to DigitalOcean on successful builds.
- **DIGITALOCEAN_ACCESS_TOKEN**: The API token stored as a GitHub secret used for authenticating deployments to DigitalOcean infrastructure.

## Requirements

### Requirement 1: Batch File Ingestion

**User Story:** As an API consumer, I want to submit a batch file for processing and receive an immediate Job ID, so that I can track and retrieve results without blocking.

#### Acceptance Criteria

1. WHEN a valid Batch_File path is submitted via POST /jobs, THE Batch_Engine SHALL parse the file, validate the array structure, and return a Job_ID within 500ms.
2. WHEN a Batch_File is accepted, THE Batch_Engine SHALL begin background processing without blocking the HTTP response.
3. IF the submitted file path does not exist, THEN THE Batch_Engine SHALL return an HTTP 404 response with a descriptive error message.
4. IF the submitted file contains malformed JSON, THEN THE Batch_Engine SHALL return an HTTP 422 response indicating the parsing failure location.
5. IF the submitted file contains an empty array, THEN THE Batch_Engine SHALL return an HTTP 422 response stating that the batch must contain at least one Prompt_Item.

### Requirement 2: Scatter-Gather Distribution

**User Story:** As a system operator, I want prompt items distributed across a bounded worker pool in parallel chunks, so that throughput is maximized without resource exhaustion.

#### Acceptance Criteria

1. WHEN background processing begins, THE Batch_Engine SHALL partition the Prompt_Item array into Chunks based on a configurable chunk size.
2. THE Worker_Pool SHALL enforce a maximum concurrency limit that bounds the number of simultaneously active inference calls.
3. WHEN a Chunk is assigned to the Worker_Pool, THE Worker_Pool SHALL invoke the Inference_Endpoint for each Prompt_Item in that Chunk concurrently up to the concurrency limit.
4. WHILE workers are processing, THE Batch_Engine SHALL track the count of completed, pending, and failed Prompt_Items in the State_Store.
5. THE Worker_Pool SHALL use cost-efficient model configurations (meta-llama-3-8b-instruct) as the default Inference_Endpoint target.

### Requirement 3: API Backpressure Control

**User Story:** As a system operator, I want workers to gracefully handle rate-limiting from upstream endpoints, so that no prompt items are dropped due to throttling.

#### Acceptance Criteria

1. WHEN a worker receives an HTTP 429 response from the Inference_Endpoint, THE Backpressure_Controller SHALL retry the request after an exponential back-off delay with random jitter.
2. THE Backpressure_Controller SHALL increase the back-off delay exponentially on consecutive 429 responses for the same request, starting from a base delay of 1 second up to a maximum delay of 60 seconds.
3. THE Backpressure_Controller SHALL apply random jitter of up to 25% of the computed delay to prevent thundering-herd synchronization across workers.
4. WHEN the maximum retry count (configurable, default 5) is exceeded for a single Prompt_Item, THE Backpressure_Controller SHALL mark that item as failed and proceed to the next item.
5. WHILE backpressure is detected across multiple workers, THE Worker_Pool SHALL reduce effective concurrency to avoid amplifying rate-limit conditions.

### Requirement 4: Partial Failure Isolation and Reporting

**User Story:** As an API consumer, I want individual item failures to be isolated from the overall batch, so that one bad input does not prevent successful items from completing.

#### Acceptance Criteria

1. IF a worker encounters a persistent HTTP 5xx error for a Prompt_Item after exhausting retries, THEN THE Batch_Engine SHALL record that item as failed with the error details and continue processing remaining items.
2. IF a Prompt_Item contains corrupt or unparseable input data, THEN THE Batch_Engine SHALL record a validation error for that item and skip processing without invoking the Inference_Endpoint.
3. WHEN all Prompt_Items in a Job have been processed or failed, THE Result_Aggregator SHALL compile a structured report containing successful responses and a separate error manifest.
4. THE Result_Aggregator SHALL include in the error manifest: the Prompt_Item index, the error type, the HTTP status code (if applicable), and the error message.

### Requirement 5: Job Status Tracking

**User Story:** As an API consumer, I want to poll for job progress, so that I can monitor batch completion in real time.

#### Acceptance Criteria

1. WHEN a GET /jobs/{id}/status request is received for a valid Job_ID, THE Batch_Engine SHALL return the current job state (queued, processing, completed, failed) along with progress counters (total, completed, failed, pending).
2. IF a GET /jobs/{id}/status request references a non-existent Job_ID, THEN THE Batch_Engine SHALL return an HTTP 404 response.
3. WHEN a job transitions from processing to completed, THE State_Store SHALL record a completion timestamp.

### Requirement 6: Result Download

**User Story:** As an API consumer, I want to download the compiled results of a completed batch job, so that I can consume the inference outputs programmatically.

#### Acceptance Criteria

1. WHEN a GET /jobs/{id}/download request is received for a completed Job, THE Batch_Engine SHALL return the full structured report as a JSON response containing the successful results array and the error manifest.
2. IF a GET /jobs/{id}/download request is received for a Job that is still processing, THEN THE Batch_Engine SHALL return an HTTP 409 response indicating the job is not yet complete.
3. IF a GET /jobs/{id}/download request references a non-existent Job_ID, THEN THE Batch_Engine SHALL return an HTTP 404 response.

### Requirement 7: Memory-Efficient Scaling

**User Story:** As a system operator, I want the engine to process large batches (up to 500,000 items) without exhausting system memory, so that the system remains stable under heavy load.

#### Acceptance Criteria

1. THE Batch_Engine SHALL process Prompt_Items using streaming iteration rather than loading the entire array into memory simultaneously.
2. THE Result_Aggregator SHALL flush completed results to the State_Store in configurable batch intervals (default: every 100 items) rather than accumulating all results in memory.
3. WHILE processing a batch exceeding 10,000 items, THE Batch_Engine SHALL limit in-memory working set to the current active Chunk plus one prefetched Chunk.
4. THE Batch_Engine SHALL expose a configurable memory ceiling parameter that, when approached, pauses Chunk dispatch until memory usage decreases.

### Requirement 8: Streaming State Persistence (Phase 2 — HLD Only)

**User Story:** As a system operator, I want intermediate results persisted to external storage during processing, so that progress is not lost if the server crashes.

#### Acceptance Criteria

1. WHILE a Job is processing, THE Streaming_Persister SHALL write completed Chunk results to a DigitalOcean Spaces bucket at configurable intervals (default: every completed Chunk).
2. WHEN the Batch_Engine restarts after a crash, THE Streaming_Persister SHALL detect previously persisted Chunks and resume processing from the last persisted checkpoint.
3. THE Streaming_Persister SHALL organize persisted data by Job_ID and Chunk index for deterministic reassembly.
4. IF a write to DigitalOcean Spaces fails, THEN THE Streaming_Persister SHALL retry up to 3 times with exponential back-off before logging the failure and continuing in-memory-only mode.

### Requirement 9: Webhook Notification (Phase 2 — HLD Only)

**User Story:** As an external system integrator, I want to register a callback URL that is notified when a batch job completes, so that I can react to completions without polling.

#### Acceptance Criteria

1. WHEN a POST /jobs request includes a callback_url field, THE Batch_Engine SHALL store the URL and associate it with the Job.
2. WHEN a Job transitions to completed or failed state, THE Webhook_Notifier SHALL send an HTTP POST to the registered callback_url containing the Job_ID, final status, and summary counters.
3. IF the webhook delivery fails, THEN THE Webhook_Notifier SHALL retry up to 3 times with exponential back-off before marking the notification as undeliverable.
4. THE Webhook_Notifier SHALL include an HMAC signature header in webhook payloads to allow receivers to verify authenticity.

### Requirement 10: CI/CD Pipeline and DigitalOcean Deployment

**User Story:** As a developer, I want an automated CI/CD pipeline that runs the full test suite on every push and deploys to DigitalOcean on success, so that regressions are caught before merge and production stays up to date.

#### Acceptance Criteria

1. WHEN code is pushed to the repository, THE CI_Pipeline SHALL execute the full unit and integration test suite via GitHub Actions.
2. THE CI_Pipeline SHALL fail the build if any test fails or if code coverage drops below 80%.
3. THE CI_Pipeline SHALL run linting checks (ruff or equivalent) and type checks (mypy) before executing tests.
4. WHEN all tests pass on the main branch, THE CI_Pipeline SHALL deploy the application to DigitalOcean using doctl or Docker push to DigitalOcean Container Registry.
5. THE CI_Pipeline SHALL authenticate to DigitalOcean using the DIGITALOCEAN_ACCESS_TOKEN stored as a GitHub Actions secret (configured via `gh secret set DIGITALOCEAN_ACCESS_TOKEN`).
6. THE CI_Pipeline SHALL include a deploy step that builds the Docker image, pushes it to DigitalOcean Container Registry, and triggers a rolling update on the DigitalOcean App Platform or Droplet.

### Requirement 11: API Documentation and Quickstart

**User Story:** As a developer, I want clear documentation covering setup and usage against a sample batch, so that I can onboard and run the system quickly.

#### Acceptance Criteria

1. THE Batch_Engine repository SHALL include a README with quickstart commands to run the system against the 1,000-prompt sample_batch.json template.
2. THE README SHALL document all API endpoints with request/response schemas.
3. THE README SHALL include an architecture flow diagram showing the ingestion track, scatter pool segmentation, backpressure throttling, and gather collection layers.
4. THE README SHALL discuss architectural scaling thresholds and memory management strategies for datasets up to 500,000 items.

### Requirement 12: Web User Interface

**User Story:** As an API consumer, I want a simple web-based UI served alongside the backend, so that I can submit jobs, view job status, and download results without using curl or external tools.

#### Acceptance Criteria

1. THE Web_UI SHALL be served as static files from the FastAPI backend at the root path (/).
2. THE Web_UI SHALL provide a form to submit a Batch_File path (maximum 1024 characters) and initiate a new Job via the POST /jobs endpoint.
3. WHEN the Web_UI loads or when a new Job is successfully submitted, THE Web_UI SHALL fetch and display the list of all submitted Jobs with their current status (queued, processing, completed, failed) and progress counters (total, completed, failed, pending).
4. WHEN a Job submission succeeds, THE Web_UI SHALL display a confirmation message including the returned Job_ID and add the new Job to the displayed list.
5. IF a Job submission or status request fails due to a network error or non-2xx HTTP response, THEN THE Web_UI SHALL display an error message indicating the failure reason and preserve any user-entered form data.
6. WHEN a Job reaches completed state, THE Web_UI SHALL provide a download button that retrieves the result via GET /jobs/{id}/download.
7. WHILE a Job is in queued or processing state, THE Web_UI SHALL poll the GET /jobs/{id}/status endpoint every 3 seconds and update the displayed progress, ceasing polling once the Job reaches completed or failed state.
8. THE Web_UI SHALL be implemented as a single-page application using plain HTML, CSS, and JavaScript (or a minimal framework such as Vue or React) with no server-side rendering dependency.

### Requirement 13: GitHub Repository Setup and Deployment Instructions

**User Story:** As a developer, I want clear terminal commands and instructions for initializing the repository, setting up GitHub CI/CD with DigitalOcean secrets, and verifying the deployment pipeline, so that I can go from code to production quickly.

#### Acceptance Criteria

1. THE Batch_Engine repository SHALL include documentation with terminal commands for initializing the git repository (`git init`, `git add .`, `git commit -m "initial commit"`).
2. THE documentation SHALL include the command to create a GitHub repository (`gh repo create async-batch-processor --public --source=. --push`).
3. THE documentation SHALL include instructions for configuring the DigitalOcean API token as a GitHub secret using `gh secret set DIGITALOCEAN_ACCESS_TOKEN`.
4. THE documentation SHALL present all terminal commands in a sequential, numbered list ordered by execution dependency, so that a developer can execute them top-to-bottom without reordering.
5. THE documentation SHALL describe the full deployment workflow: push to main triggers GitHub Actions, which runs tests, builds the Docker image, pushes to DigitalOcean Container Registry, and deploys to DigitalOcean App Platform.
6. THE documentation SHALL include verification steps specifying: checking GitHub Actions run status via `gh run list` or the Actions tab, verifying the deployment health endpoint returns HTTP 200 via `curl`, and verifying the DigitalOcean app status via `doctl apps list`.
7. THE documentation SHALL include the command to push code to the remote repository (`git push -u origin main`).
8. THE documentation SHALL include prerequisite checks listing the required CLI tools (git, gh, doctl, docker) with version-check commands (`git --version`, `gh --version`, `doctl version`, `docker --version`) and required authentication steps (`gh auth login`, `doctl auth init`) before any setup commands.
9. IF a deployment workflow step fails, THEN THE documentation SHALL include troubleshooting guidance specifying: how to view failed GitHub Actions logs (`gh run view --log-failed`), how to verify secret configuration (`gh secret list`), and how to verify DigitalOcean Container Registry access (`doctl registry login`).
