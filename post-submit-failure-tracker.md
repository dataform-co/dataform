# Post-submit failure tracker

## Overview

Read-only scanner for failed Bazel post-submit tests on `main`.

The scanner retrieves Cloud Build runs and Cloud Logging entries,
identifies failed Bazel targets, and produces a JSON report.

No issues are created or modified.

## Architecture

A dedicated Cloud Build trigger is planned to run every 15 minutes. The trigger will be configured and activated by the maintainer.

- Schedule: `*/15 * * * *`
- Build config: `cloudbuild-post-submit-failure-tracker.yaml`
- Scan window: 24 hours by default
- Region: `us-central1`
- Project: `dataform-open-source`

The existing post-submit test pipeline remains unchanged.

## Validation

- 59 Python unit tests passed.
- Bazel failure detection supports Cloud Build step prefixes and variable whitespace.
- Cloud Build and Cloud Logging API response structures are validated.
- Cloud Build time filtering verified against the API.
- Pagination limits and repeated tokens tested.
- CLI offline validation tested.
- Read-only scanning tested with mocks.
- No real issues created.

## Execution

Offline validation:

`python3 scripts/post_submit_failure_tracker.py --trigger-id test --dry-run`

Read-only scan:

`python3 scripts/post_submit_failure_tracker.py --trigger-id TRIGGER_ID --scan`

The scan requires `CLOUD_BUILD_ACCESS_TOKEN`, supplied by the
Cloud Build execution environment.

## Pending activation

- Configure the dedicated scheduled Cloud Build trigger.
- Set `_POST_SUBMIT_TRIGGER_ID` to the actual trigger ID.
- Grant Cloud Build and Cloud Logging read permissions.
- Validate real API access using the execution service account.
- Confirm log completeness and failure detection.
- Implement the approved issue-tracker integration.
- Add persistent deduplication before enabling publishing.

## Limitations

- Failure detection uses Bazel text summaries rather than BEP.
- Missing or unrecognized failures generate warnings.
- Build ID deduplication is performed during failure detection and reused by issue-action planning. Deduplication is limited to a single scan.
- The scanner does not publish issues.
- No scheduled trigger has been activated.
- Failed builds without recognized Bazel targets are included in the JSON report with `status: unresolved` and `reason: no_failed_targets_detected`.
- Duplicate Build IDs are processed only once per scan, including unresolved builds.
- Unresolved results may indicate delayed logs or unsupported Bazel failure formats.
- Deduplication across scheduled runs is not yet persistent. Each run may rediscover failures within the 24-hour scan window.
- Automatic retries and issue publishing are not yet implemented.
