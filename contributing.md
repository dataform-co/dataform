# Contributing

Dataform is a TypeScript project, using [Bazel](https://bazel.build) as a build tool. To scope out work, please [check existing issues (which includes feature requests)](https://github.com/dataform-co/dataform/issues) or [open a discussion thread](https://github.com/dataform-co/dataform/discussions)!

## Getting Started

First :fork_and_knife: [fork this repository](https://github.com/dataform-co/dataform/fork), clone it to your desktop, and navigate within.

### Requirements

#### [Bazel](https://bazel.build)

Bazel is a build system which we used to build the project and run tests.

The easiest way to install the correct Bazel version is through Bazelisk via [NPM](https://nodejs.org/en/download/):

```
npm i -g @bazel/bazelisk
```

### Run the CLI

You can run the project as you would the `npm` installation of `@dataform/cli`, but replace `dataform` with `./scripts/run`.

For example, to print out the default help information:

```bash
./scripts/run help
```

Check the [docs](https://cloud.google.com/dataform/docs/reference/dataform-cli-reference) for more examples.

_Note: If you are running Bazel on a **Mac**, this or any step that requires building may fail with a `Too many open files in system` error. This is [due to a limitation](https://github.com/angular/angular-bazel-example/issues/178) on the default maximum open file descriptors. You can increase the limit by running `sudo sysctl -w kern.maxfiles=<LARGE_NUMBER>` (we use `65536`)._

### Test

The following command runs tests for @dataform/core:

```bash
bazel test //core/...
```

### Unit Test

You can run all unit tests across the project by running this script:

```bash
./scripts/run_tests
```

### Integration Test

Integration tests run against BigQuery using [Application Default Credentials (ADC)](https://cloud.google.com/docs/authentication/application-default-credentials). No service account keys are stored in the repository.

1. **Authenticate with ADC:**

   ```bash
   gcloud auth application-default login
   ```

   Alternatively, you can set `GOOGLE_APPLICATION_CREDENTIALS=/path/to/key.json` in your environment.

   Don't add `--impersonate-service-account` here: the default test configuration already impersonates the test service account (see below).

2. **Required IAM roles:**

   By default, tests run in the `dataform-open-source` project as the `dataform-testing@dataform-open-source.iam.gserviceaccount.com` service account, which your ADC identity impersonates. This requires `roles/iam.serviceAccountTokenCreator` (Service Account Token Creator) on that service account, which members of the Dataform team have, and the IAM Service Account Credentials API (`iamcredentials.googleapis.com`) enabled in your ADC quota project.

   When running against your own GCP project (see the next step), your Google account (or service account) needs the following IAM roles on that project instead:
   - `roles/bigquery.jobUser` (BigQuery Job User)
   - `roles/bigquery.dataEditor` (BigQuery Data Editor)

   Additionally, the Lakehouse E2E suite (`//cli:index_lakehouse_e2e_test`) requires a pre-existing BigLake Iceberg `lakehouse` catalog and namespace in your project (`df_integration_test_catalog` / `df_integration_test_ns` by default, in your test location) with permissions to create, alter, and drop tables in that namespace (for example `roles/biglake.admin` and `roles/storage.objectAdmin` on the catalog's bucket). To point the test at a custom catalog, namespace, or location on your own project, set `INTEGRATION_TEST_LAKEHOUSE_CATALOG`, `INTEGRATION_TEST_LAKEHOUSE_NAMESPACE`, and/or `INTEGRATION_TEST_LAKEHOUSE_LOCATION` in your environment when running with `--config=integration`.

3. **Configure the target GCP project (optional for `dataform-open-source` members):**

   By default, the committed `test_credentials/bigquery.default.json` points to `"projectId": "dataform-open-source"` and `"location": "US"`, and sets `"impersonateServiceAccount"` to the test service account.
   To run integration tests against your own GCP project without modifying tracked files, create a git-ignored `test_credentials/bigquery.json` file, which takes precedence over the default. If you already have a `test_credentials/bigquery.json` from the previous setup, it keeps working:

   ```json
   {
     "projectId": "my-gcp-project",
     "location": "US"
   }
   ```

   Without `"impersonateServiceAccount"`, tests run as your ADC identity. Add it to impersonate a service account of your own instead.

   _(Optional)_ If you still want to test with an explicit service account key inside the Dataform credentials file rather than ADC, you can include the `"credentials"` field containing the JSON key serialized as a string (`jq -Rsa < path/to/key.json`).

   - `universeDomain` (optional): the universe domain to connect to (e.g. `s3nsapis.fr`). Leave unset to use the default Google Default Universe (GDU). Set this only when targeting a non-default universe such as a Trusted Partner Cloud (TPC).

4. **Run the integration tests:**

   ```bash
   ./scripts/run_integration_tests
   ```

   To run a single integration test target directly, pass `--config=integration` so that your ADC environment is forwarded into the test sandbox:

   ```bash
   bazel test --config=integration //tests/integration:bigquery.spec
   ```

### Lint

Use the following command to check for any linting and formatting errors

```bash
./scripts/lint
```

All .ts files are expected to be formatted using prettier. You can format all .ts files by using this script:

```bash
./scripts/format
```

Alternatively, you may want to configure prettier to run on save or as a pre-commit hook.

### Changing CLI commands or options

The command list, usage lines and argument/option tables in [`cli/README.md`](cli/README.md) are generated from the CLI command and option definitions in `cli/` (e.g. an option's `describe`), between `<!-- BEGIN GENERATED: ... -->` and `<!-- END GENERATED: ... -->` markers. If you add, remove or change a command, positional argument or option:

1. Change the definition in `cli/` (not the generated blocks in the README, which are overwritten).
2. Regenerate the README:

   ```bash
   bazel run //cli:update_readme
   ```

3. Update the hand-written parts of `cli/README.md` (command descriptions, Notes, examples) if needed, and commit them together with your change.

Option descriptions are shown both in `dataform help` and in the README, so keep them plain text (no markdown) and put longer explanations in the command's Notes in the README. The unit tests fail if the README is out of date (`./scripts/run_tests`, also run in CI); you can run just this check with `bazel test //cli:readme_generated_test`.

### Changing `@dataform/core` public APIs or protos

Structured reference tables and export lists in [`core/README.md`](core/README.md) (`workflow_settings.yaml` fields, SQLX context functions, `Session` globals and package exports) are generated from `core/`, `packages/@dataform/core/index.ts` and `protos/` between `<!-- BEGIN GENERATED: ... -->` and `<!-- END GENERATED: ... -->` markers. If you change those definitions or their summary comments:

1. Change the definition or first-paragraph JSDoc/proto comment in `core/` or `protos/` (not the generated blocks in `core/README.md`).
   - Use a custom `@signature` JSDoc tag (for example, `@signature \`ref(name)\` / \`ref(schema, name)\``) when a method accepts multiple calling conventions that a single TypeScript parameter list doesn't express clearly.
   - Mark internal-only exports with `@internal` so documentation extractors skip them.
2. Regenerate the README:

   ```bash
   bazel run //core:update_readme
   ```

3. Update the hand-written sections or examples in `core/README.md` (such as bundled `.proto` summaries) if needed, and commit them together with your change.

You can run the staleness check directly with `bazel test //core:readme_generated_test`.

### Changing config protos or `@dataform/core` JS API docs

The [configs reference](docs/reference/configs.md) is generated from `protos/configs.proto`, `protos/extension.proto` and `protos/property_graph_config.proto`, and the class pages in `docs/reference/` (`session.md`, `table.md`, `view.md`, etc.) are generated from `core/session.ts` and `core/actions/*.ts`. Comments are used as markdown, so wrap placeholders such as `<name>` in backticks, and give every documented public class member an explicit type or return type. If you change those files:

1. Change the definition or comment in `protos/` or `core/` (not `docs/reference/*.md`, which are overwritten).
2. Regenerate the pages:

   ```bash
   bazel run //docs:update_reference
   ```

3. Commit the regenerated pages together with your change.

The unit tests fail if any generated page is out of date (`./scripts/run_tests`, also run in CI); you can run just this check with `bazel test //docs:reference_generated_test`. Section anchors and relative links across `docs/reference/` are checked by `bazel test //docs:reference_links_test`.

### Canary test

In CI, a script builds the Core bundle the same way it would be prepared for publishing to npm, and attempts to use it to compile a sample project using Dataform's Google Cloud interface. This ensures changes to Core do not break the Cloud backend.

If you expect your changes to affect the output of the Cloud API's projects.locations.repositories.compilationResults.query endpoint, you will have to regenerate the baseline file that the output is compiled against. Use this script:

```bash
./scripts/regenerate_canary_baseline
```

The script uses dataform-open-source GCP project by default; to run it on your own project, you have to provide a tools/canary/config.local.env with the same variables as in the default tools/canary/config.env. The projects will need to include a Dataform repository and a Cloud Storage bucket to store the bundle in, as well as a service account with access to that bucket.

Once this file is provided, you can also run the canary test itself on your own project by using the script:

```bash
./scripts/run_canary_test
```

### Negative canary test

Another script, running on each PR that touches relevant paths as well as periodically on `main`, checks that the canary test fails as expected when provided with a faulty Core bundle. The purpose is to guard against potential false negatives introduced by changes to the tests or the Cloud backend.

The script reuses `./scripts/run_canary_test`, and thus requires the same configuration to run locally.

To run the negative test, provide the path to a test case directory containing the Core bundle (`package.tar.gz`) and one of:

- `expected_error.json`, with the expected compilation error, or
- `version.txt`, with the expected Core version, if the bundle is expected to compile but return unexpected output.

The existing test cases are described in [`tools/canary/negative/README.md`](tools/canary/negative/README.md). Example:

```bash
./scripts/run_negative_canary_test tools/canary/negative/failed_import
```

### Building

Building the CLI will build most of the required components.

```bash
bazel build cli
```

### Add New NPM Dependencies

Global pnpm installations will throw errors when installing packages, instead you should use:

```bash
$ bazel run -- @pnpm --dir "$PWD" add --workspace-root ...
```

Replace "$PWD" with path to the project directory if running from outside it. The --dir option is necessary, otherwise pnpm will install in Bazel's ephemeral output directory tree. The --workspace-root option is needed because of `pnpm-workspace.yaml` (see [Automated Dependency Updates](#automated-dependency-updates)); without it, `pnpm add` fails with `ERR_PNPM_ADDING_TO_ROOT`.

pnpm will use the registry specified in ~/.npmrc by default. When building in the Cloud, this will be set to a trusted internal registry, which makes new package versions available only some time after they're published. If you have access to that registry, use it in ~/.npmrc when you add or update dependencies: pnpm then only picks versions that CI can install. Otherwise, a public registry like https://registry.npmjs.org/ works too, but a version that was published recently may not be installable in CI yet. Before committing, make sure pnpm-lock.yaml does not contain tarball: fields (pnpm only adds them when a registry serves packages from non-standard URLs, for example some mirrors or proxies, so you shouldn't normally see them with the public npm registry).

Additionally, installed NPM dependencies need to be added to the `deps` of `ts_library` rules by
prefixing them with `//:node_modules/...`.

### Update Transitive NPM Dependencies

With pnpm, Dependabot can only update direct dependencies (the ones listed in `package.json`). A vulnerable transitive dependency is fixed by adding or updating an entry in `overrides` in `pnpm-workspace.yaml` and regenerating the lockfile:

```bash
$ bazel run -- @pnpm --dir "$PWD" install --lockfile-only
```

Prefer a range (for example `"^3.1.9"`) over an exact version in overrides, so later compatible releases can be picked up without editing the override. A range resolves to the newest matching version available in your registry when you regenerate the lockfile, so check that this version can be installed in CI (see above). Use an exact version when the override intentionally forces a version outside the range requested by the package that depends on it, or when the newest version in the range isn't available in CI yet.

### Automated Dependency Updates

Dependency updates are proposed automatically (see `.github/dependabot.yml`):

- **Security updates:** Dependabot updates vulnerable direct dependencies, and the Security updates workflow fixes vulnerable transitive ones (`deps/security-updates`).
- **Version updates:** every night Dependabot checks for new minor and patch versions of all direct npm dependencies and Bazel modules (`MODULE.bazel`), and every week for new versions of the GitHub Actions used by the workflows, including major ones (a new major of an action usually only moves it to a newer Node.js runtime, and GitHub retires the old runtimes). They're grouped into a few PRs (npm `dependencies`, npm `devDependencies`, Bazel modules, GitHub Actions), and each group PR is kept updated to the newest versions. npm versions are proposed 21 days after their release, when they're usually available in the registry used by CI.
- **Toolchain updates:** every night the Toolchain updates workflow (`scripts/update_toolchain_versions`) updates Bazel (`.bazelversion` and the `gcr.io/bazel-public/bazel` image of the Cloud Build steps, together), Node.js (`MODULE.bazel`) and pnpm (`packageManager` in `package.json`) within their current major version, and opens or updates a PR from `deps/toolchain-updates` (labels `dependencies` and `toolchain`).
- **Majors** (except for GitHub Actions) aren't proposed automatically; they're updated by hand. Every Monday the Major updates report workflow (`scripts/report_major_updates`) lists the newer majors of the toolchain (Bazel, Node.js, pnpm, with end-of-life dates), Bazel modules and direct npm dependencies in the "Major updates available" issue (label `major-updates`), to plan the upgrades. To see the report locally, run `./scripts/report_major_updates`.

`pnpm-workspace.yaml` limits pnpm to the root project. Dependabot runs `pnpm update -r`, which would otherwise also try to read the `package.json` files of the test fixtures under `tests/`.

To merge one of these PRs, check the changes and the release notes, and approve it. The required Cloud Build checks start on their own on every push to the PR's branch (see [Cloud Build tests on pull requests](#cloud-build-tests-on-pull-requests)). The Dependency PR auto-merge workflow then enables auto-merge, and GitHub merges the PR once the checks pass. If the checks have already finished when you approve, the workflow merges the PR right away, but only if no check failed: a `neutral` result passes (the `CodeQL` check is sometimes `neutral` with "configurations not found" on Dependabot PRs, which means the analyses didn't run on that commit, not that anything was found), while a failed check that isn't required leaves the PR unmerged with a warning in the workflow run. If the bot pushes new versions after your approval, the workflow dismisses the approval and disables auto-merge, so approve again after checking the new changes (approvals on other PRs aren't affected). If a new version breaks something, fix it in the PR, or exclude the version with an `ignore` entry in `.github/dependabot.yml` and open an issue.

To bring a Dependabot PR (`dependabot/*` branches) up to date with `main`, comment `@dependabot rebase` instead of clicking **Update branch**. "Update branch" adds a merge commit made by you, and Dependabot then treats the branch as edited by someone else: it stops rebasing the PR and moving it to newer versions. If that already happened, comment `@dependabot recreate` (it drops any commits that were added to the branch). Dependabot confirms a command with a thumbs-up reaction on the comment within a few seconds. Sometimes it doesn't pick a command up (there's no reaction): try again later, or wait for its nightly run, which also rebases its PRs. The Dependency PR auto-merge workflow keeps a note about this at the top of each Dependabot PR (`scripts/dependabot_pr_note`). The PRs from `deps/security-updates` and `deps/toolchain-updates` are opened by our own workflows, so "Update branch" is fine there.

### Automated Version Bumps

Merging a change of `DF_VERSION` in `version.bzl` to `main` publishes the npm packages. Every week a scheduled Cloud Build trigger runs `cloudbuild-version.yaml` (`scripts/create_version_bump_pr`), which opens a PR titled `chore: bump DF_VERSION from X to Y (automated)` from the branch `npm_version_<version>` that increases the patch version (or bumps the minor version and resets patch to `0` when unreleased commits include a Conventional Commits breaking change):

- If `main` has no commits since the last change of `version.bzl`, there is nothing to release and no PR is opened.
- If an automated bump PR for the next version is already open, it is kept and its branch is brought up to date with `main`. If it changes anything other than `version.bzl`, the job disables auto-merge on it and leaves it alone.
- Automated bump PRs for any other version (for example after a manual version bump was merged or a breaking commit landed on `main`) are closed and their branches are deleted.

To release, check that the PR only changes the version in `version.bzl` and approve it. Auto-merge is normally already enabled (the job logs a warning if it couldn't enable it), so GitHub merges the PR once the required checks pass and its branch is up to date with `main`. If `main` moves ahead before that, update the branch or wait for the next run of the job. To release at any other time, or to bump the minor or major version manually, open a version bump PR by hand.

To hold a release, don't approve the PR. Turning auto-merge off or closing the PR doesn't hold it: the next run enables auto-merge again or opens a new PR. Don't push other changes to an `npm_version_<version>` branch, since the job resets such a branch when no open PR uses it.

The trigger sets the GitHub account that owns these PRs in the `_GITHUB_USER` and `_GITHUB_EMAIL` substitutions. Run it with `_DRY_RUN=true` to only log what the job would do.

## Windows Support

The Dataform CLI is supported on Windows 10 and 11 in both **Command Prompt (`cmd.exe`)** and **PowerShell**.

### Prerequisites & Setup

- **Node.js**: Node.js 24.15+ LTS is required.
- **Git line endings**: This repository includes a `.gitattributes` file (`* text=auto eol=lf`) that enforces LF line endings automatically without changing your global Git configuration. For user Dataform projects checked out with CRLF (`core.autocrlf=true`), `dataform format` and `dataform format --check` are CRLF-aware and normalize line endings before comparing.
- **Symlinks & Long Paths**: If using Bazel or deep `node_modules` hierarchies on Windows, enable [Windows Developer Mode](https://learn.microsoft.com/en-us/windows/apps/get-started/enable-your-device-for-development) or enable `core.longpaths` for this repository:
  ```bash
  git config core.longpaths true
  ```

### Development & Path Conventions

- **Canonical Forward Slashes**: Dataform's internal graph contracts, table names, and proto file paths require canonical POSIX forward slashes (`/`). Even on Windows, definitions must resolve as `definitions/my_table.sqlx` rather than with backslashes (`\`).
- **Cross-Platform Path Helpers**: Use the `Path` utility in `core/path.ts` (`Path.toPosixPath`, `Path.startsWithPath`, `Path.join`, `Path.normalize`, `Path.relativePath`, `Path.dirName`, `Path.basename`). It handles mixed separators and Windows drive letters (e.g. `C:\` vs `c:/`) automatically.

### Running Windows Smoke Tests

The smoke test suite lives in `cli/tests/windows/smoke_test.ts` and is bundled by Bazel into a
single file that only needs Node.js to run. Build it on Linux, macOS or WSL (or download the
`windows-smoke-test` artifact from a CI run of `.github/workflows/test.yaml`):

```bash
bazel build //cli/tests/windows:smoke_test_bundle //packages/@dataform/cli:package_tar //packages/@dataform/core:package_tar
# -> bazel-bin/cli/tests/windows/smoke_test_bundle.js
```

Then, on Windows, install the CLI globally and run the bundle through the shell you want to test:

- **In PowerShell**:

  ```powershell
  npm install -g path\to\cli\package.tar.gz
  node smoke_test_bundle.js --shell powershell --core-tarball path\to\core\package.tar.gz
  ```

- **In Command Prompt (`cmd.exe`)**:

  ```cmd
  npm install -g path\to\cli\package.tar.gz
  node smoke_test_bundle.js --shell cmd --core-tarball path\to\core\package.tar.gz
  ```

Without `--core-tarball`, the `@dataform/core` version pinned by `dataform init` is installed from
the npm registry instead. Without `--shell`, the CLI bundle is run directly with Node (bypassing
the `dataform.cmd` launcher), which also works on Linux and macOS.

### Windows CI on GitHub Actions

All pull requests run the `CLI smoke tests (Windows, Node 24.15.0)`,
`CLI smoke tests (Windows, Node 24)`, and
`CLI smoke tests (Windows, Node 26)` jobs on `windows-latest` via `.github/workflows/test.yaml`,
as well as `CLI unsupported Node check (Linux, Node 22)` on `ubuntu-latest`.
Each installs the CLI tarball built by the Linux job and runs the smoke tests under both PowerShell
and `cmd.exe`, with `@dataform/core` installed from the locally built tarball.

## The Contribution Process

1. Decide on what you'd like to contribute. The majority of open-source contributions come from:

   1. Someone deciding they want a feature that is not currently present, and which isn't a priority for the team.

   1. Embracing the community aspect of open source (or getting that commit count up) and solving an issue.

1. Plan out the change, and whether it is feasible.

   1. If you're unsure of the scope of the change, then ask in the issue or [create a discussion](https://github.com/dataform-co/dataform/discussions).

   1. We'd much prefer multiple smaller code changes than a single large one.

   1. Avoid changing core functionality over a long time frame. Our development process is very dynamic, so if your code depends on lots of other parts of the project, then it is likely to be out of date by the time you finish!

   1. If you're solving an issue, be sure to comment to make it known that you are currently solving it. Unless we have worked with you before, it is unlikely that we will lock the issue to you.

1. Begin materialising your masterpiece.

   1. Create a feature branch based on `main` ([link](https://github.com/dataform-co/dataform/tree/main)) for development work.

1. Once done, review your code, run the tests, **[check for common mistakes](#common-pull-request-mistakes)** and then open a pull request.

   1. Tidy the code by removing erronous log statements. Comment difficult to interpret sections. Make sure functions are names appropriately. We will review the pull request mainly by the git difference.

   1. Assign a reviewer. Pick anyone on the team who seems to contribute a lot and they will refer it onto whoever is most responsible for the given subsystem.

1. Discuss and process any changes requested.

   1. It's unlikely your pull request will be perfect immediately; there will likely be some changes requested, whether it's to do with style or a more fundamental issue.

   1. The automated integration tests must pass.

   1. Once a pull request is accepted and all automated integration tests are passing, we will merge it for you.

### Cloud Build tests on pull requests

The integration tests and the canary test run in Cloud Build and report the required checks `test-push-trigger` and `canary-test-push-trigger` on the PR.

- **PRs from a branch of this repo** (including the dependency bot PRs): the tests start on every push. Nothing else is needed.
- **PRs from forks:** the tests run code with access to the test project, so a maintainer (a user with write access) has to look at the changes first. The tests start within a few minutes, in one of two ways (`scripts/run_fork_pr_tests`, run every few minutes from `cloudbuild-fork-pr-tests.yaml`):
  - **Approval:** when a maintainer approves the PR at its head commit and no maintainer has requested changes. A push that changes the PR's diff needs a new approval; a push that doesn't (e.g. **Update branch**) keeps it, and the tests start again on the new commit.
  - **`/test <sha>` comment:** to see the results before approving, a maintainer comments `/test` followed by the full SHA of the commit they looked at, on a line with nothing else. Copy the SHA from the PR's **Commits** tab (the copy button next to the commit). The tests only run while that commit is the PR's head; if the PR has moved on, the bot replies and asks for a new comment.

To run a check again on the same commit (e.g. after a flaky failure), use **Re-run** on the check.

### Auto-Merge Queue for Maintainers

Because `main` requires branches to be up to date before merging, merging one PR leaves other ready PRs behind `main`. For same-repo PRs (not forks and not dependency bot PRs), click **Enable auto-merge** before or after approval to join the FIFO queue once approved:

- The **Update queued PRs** workflow (`.github/workflows/update-queued-prs.yaml`, `scripts/update_queued_prs`) automatically updates the branch of one approved, queued PR at a time after merges to `main`, keeping existing approvals and letting GitHub squash-merge once checks pass.
- PRs with merge conflicts, unresolved review threads, failed required checks, or branch updates that touch `.github/workflows/` (which the GitHub App token cannot update) are skipped so they do not block PRs behind them; update those branches manually.
- PRs without **Enable auto-merge** are left untouched and continue to work manually.

### Reporting Issues (!)

Another way we'd love for you to contribute is by flagging any issues you find. First check through the list of [existing issues](https://github.com/dataform-co/dataform/issues) for anything similar, in order to avoid duplicates. If not, then full steam ahead!

### Promoting Dataform

If you're using Dataform for interesting projects then please let people know! Reach out to [dataform-preview@google.com](dataform-preview@google.com) for marketing support.

### Common Pull Request Mistakes

1. Is it too long? Small pull requests are easier to review and merge. If you are planning on making a larger change, then talk to the team and write a document on the design.

1. Have you appropriately increased test coverage? If the operation of the change is not already tested, then tests will need to be written.

1. Is it a hack? Does it solve the problem, but it is not reliable, reproducable or extendable? In other words, [does it smell](https://en.wikipedia.org/wiki/Code_smell)?

1. Have you changed whitespace or touched unrelated code? Please avoid this as it makes pull requests far more difficult to review.

1. Are the comments useful, and is the code readable? Are the function and variable names appropriate?
