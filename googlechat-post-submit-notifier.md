# Post-submit Bazel test alerts: Google Chat notifier

## Purpose

Draft configuration: `googlechat-post-submit-notifier.yaml` sends a Google Chat notification only when the `tests` step of the post-submit Cloud Build trigger fails on the exact `main` branch. It does not modify `cloudbuild-test.yaml`, Bazel execution, or build exit status.

**Not deployed:** this is a maintainer-activation proposal. The Google Chat notifier is a Pre-GA feature.

## Before activation

1. Confirm the trigger ID for `push-to-main-test-only-trigger`; replace `TRIGGER_ID` in the YAML. Confirm that `BRANCH_NAME` is present in the completed Build event substitutions.
2. Have a Google Chat space administrator approve and create an incoming webhook for the project space (webhook creation is currently restricted). Do not commit or share the webhook URL.
3. Store the URL in Secret Manager under `dataform-post-submit-chat-webhook`, or update the YAML secret reference to the approved secret name. Grant the notifier runtime service account `roles/secretmanager.secretAccessor` on that secret only.
4. Have an infrastructure maintainer enable required APIs, including Cloud Run, and deploy the official Google Chat notifier with a Pub/Sub subscription to the existing `cloud-builds` topic. Configure the runtime service account and required Pub/Sub/Cloud Run permissions using the official deployment guide.
5. Validate the CEL filter against real completed Build events before enabling delivery. In particular, verify that `build.steps.exists(...)` and `step.status == Build.Status.FAILURE` work in the deployed notifier, and confirm the behavior of test-step timeouts.

## Validation performed

- YAML parsed successfully; filter and Secret Manager reference inspected.
- Official `googlechat:latest` image was available, and `--setup_check` returned exit code 0.
- Formatting check passed.

These checks do **not** establish correct filtering against live Pub/Sub events or successful delivery to Google Chat.

## Acceptance criteria (controlled validation)

| Scenario | Expected notification |
| --- | --- |
| `tests` step fails on `main` | One Google Chat alert with build link, ID and commit |
| `create-npmrc` or `verify-npm-from-ci-registry` fails before tests | None |
| All tests pass on `main` | None |
| `tests` fails on `main_v1` or another branch | None |
| Test step times out | Confirm expected behavior and adjust filter if necessary |
| Notifier/webhook unavailable | Build result unchanged; delivery failure observable |

Note: this alerts on failure of the **test step**, not an independently verified Bazel test-summary event. A failure inside that step before Bazel executes could still match. If strict Bazel-only classification is required, add a separate trustworthy failure signal before production activation.

## References

- Google Cloud: Configure Google Chat notifications: https://docs.cloud.google.com/build/docs/configuring-notifications/configure-googlechat
- Official notifier source and samples: https://github.com/GoogleCloudPlatform/cloud-build-notifiers
