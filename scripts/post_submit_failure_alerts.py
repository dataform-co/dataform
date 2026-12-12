#!/usr/bin/env python3
"""Report failed post-submit Cloud Build tests to GitHub."""

import argparse
import json
import os
import sys
import urllib.request

GITHUB_REPO = os.environ.get("GITHUB_REPO", "dataform-co/dataform")
GITHUB_API = "https://api.github.com"
ALERT_LABEL = "post-submit-failure"
ISSUE_MARKER = "<!-- post-submit-failure-alerts -->"
ISSUE_TITLE = "Post-submit test failures"
GITHUB_ALERT_AUTHOR = os.environ.get("GITHUB_ALERT_AUTHOR", "github-actions[bot]")


def failed_test_targets(bep_file):
    """Return failed Bazel test target labels from a BEP JSON file."""
    failed = set()

    with open(bep_file, encoding="utf-8") as events:
        for line in events:
            if not line.strip():
                continue

            event = json.loads(line)
            summary = event.get("testSummary")
            if not summary:
                continue

            status = summary.get("overallStatus")
            if status not in (
                "FAILED",
                "TIMEOUT",
                "FAILED_TO_BUILD",
                "INCOMPLETE",
                "REMOTE_FAILURE",
                "TOOL_HALTED_BEFORE_TESTING",
            ):
                continue

            label = event.get("id", {}).get("testSummary", {}).get("label")
            if label:
                failed.add(label)

    return sorted(failed)

def report_failed_targets(bep_file):
    """Print failed Bazel targets from a BEP file."""
    targets = failed_test_targets(bep_file)

    if targets:
        print("Failed Bazel test targets:")
        for target in targets:
            print("  %s" % target)
    else:
        print("No failed Bazel test targets found.")

def alert_marker(build_id):
    """Return a unique marker identifying an alerted build."""
    return "<!-- post-submit-failure:%s -->" % build_id

def format_failure_alert(details, targets):
    """Format a post-submit failure alert as Markdown."""
    lines = [
        alert_marker(details["build_id"]),
        "## Post-submit tests failed",
        "",
        "**Commit:** `%s`" % details["commit_sha"],
        "**Build ID:** `%s`" % details["build_id"],
        "**Build:** %s" % details["build_url"],
        "",
        "### Affected test targets",
        "",
    ]

    if targets:
        lines.extend("- `%s`" % target for target in targets)
    else:
        lines.append(
            "No failing test targets identified. "
            "The build may have failed before tests completed."
        )

    return "\n".join(lines)

def github_api(method, path, body=None):
    """Make an authenticated GitHub REST API request."""
    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        raise ValueError("GITHUB_TOKEN must be set")

    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": "Bearer " + token,
        "User-Agent": "post-submit-failure-alerts",
    }

    data = json.dumps(body).encode("utf-8") if body is not None else None

    request = urllib.request.Request(
        GITHUB_API + path,
        data=data,
        headers=headers,
        method=method,
    )

    with urllib.request.urlopen(request, timeout=30) as response:
        content = response.read()
        return json.loads(content) if content else None

def find_alert_issue(issues):
    """Find the dedicated post-submit failure alert issue."""
    for issue in issues:
        labels = {
            label["name"] for label in issue.get("labels", [])
        }

        if (
            ALERT_LABEL in labels
            and issue.get("user", {}).get("login") == GITHUB_ALERT_AUTHOR
            and ISSUE_MARKER in (issue.get("body") or "")
            and issue.get("state") == "open"
            and "pull_request" not in issue
        ):
            return issue

    return None

def github_api_pages(path):
    """Return all items from a paginated GitHub API endpoint."""
    items = []
    page = 1

    while True:
        separator = "&" if "?" in path else "?"
        page_path = "%s%sper_page=100&page=%d" % (
            path, separator, page
        )

        result = github_api("GET", page_path)

        if not isinstance(result, list):
            raise ValueError("Expected a list from GitHub API")

        items.extend(result)

        if len(result) < 100:
            return items

        page += 1

def get_issue_comments(issue_number):
    """Return all comments from a GitHub issue."""
    path = "/repos/%s/issues/%d/comments" % (
        GITHUB_REPO,
        issue_number,
    )
    return github_api_pages(path)

def is_build_reported(issue_number, build_id):
    """Check whether a build has already been reported in an issue."""
    marker = alert_marker(build_id)
    return any(
        marker in (comment.get("body") or "")
        for comment in get_issue_comments(issue_number)
    )

def publish_failure_alert(issue_number, details, targets, dry_run=False):
    """Publish a failure alert unless the build was already reported."""
    build_id = details["build_id"]

    if is_build_reported(issue_number, build_id):
        print("Build %s already reported; skipping." % build_id)
        return False

    body = format_failure_alert(details, targets)

    if dry_run:
        print("[dry run] Would publish alert:")
        print(body)
        return False

    path = "/repos/%s/issues/%d/comments" % (
        GITHUB_REPO,
        issue_number,
    )

    github_api("POST", path, {"body": body})
    print("Published alert for build %s" % build_id)
    return True

def get_alert_issue():
    """Find the dedicated open GitHub issue for post-submit alerts."""
    path = "/repos/%s/issues?state=open&labels=%s" % (
        GITHUB_REPO,
        ALERT_LABEL,
    )
    issues = github_api_pages(path)
    return find_alert_issue(issues)

def create_alert_issue():
    """Create the dedicated issue for post-submit failure alerts."""
    path = "/repos/%s/issues" % GITHUB_REPO

    return github_api("POST", path, {
        "title": ISSUE_TITLE,
        "body": (
            ISSUE_MARKER + "\n\n"
            "Automated alerts for failed post-submit tests on main.\n\n"
            "Each new failed build is reported in a comment."
        ),
        "labels": [ALERT_LABEL],
    })

def report_to_github(details, targets, dry_run=False):
    """Report a build failure to the dedicated GitHub issue."""
    issue = get_alert_issue()

    if issue is None:
        if dry_run:
            print("[dry run] Would create the post-submit failure alert issue.")
            print(format_failure_alert(details, targets))
            return False

        issue = create_alert_issue()

    return publish_failure_alert(
        issue["number"],
        details,
        targets,
        dry_run=dry_run,
    )

def cloudbuild_failure_bep(workspace):
    """Return the BEP file for the failed Cloud Build test group."""
    status_file = os.path.join(workspace, "test-exit-code")

    try:
        with open(status_file, encoding="utf-8") as f:
            status = int(f.read().strip())
    except (OSError, ValueError) as error:
        raise ValueError(
            "Missing or invalid test-exit-code"
        ) from error

    if status == 0:
        return None

    group_file = os.path.join(workspace, "failed-test-group")

    try:
        with open(group_file, encoding="utf-8") as f:
            group = f.read().strip()
    except OSError:
        group = None

    filenames = {
        "unit": "unit-tests-bep.json",
        "integration": "integration-tests-bep.json",
    }

    return os.path.join(
        workspace,
        filenames.get(group, "missing-test-results.json"),
    )

def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Report failed post-submit Cloud Build tests."
    )
    parser.add_argument("bep_file", nargs="?")
    parser.add_argument(
        "--cloudbuild",
        action="store_true",
        help="Read test status and BEP from the Cloud Build workspace.",
    )
    parser.add_argument(
        "--publish",
        action="store_true",
        help="Publish the failure alert to GitHub.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show the alert without publishing it.",
    )

    args = parser.parse_args(argv)

    if args.cloudbuild:
        branch = os.environ.get("BRANCH_NAME")

        if branch != "main":
            print("Skipping post-submit alert: branch is not main.")
            return

        bep_file = cloudbuild_failure_bep(os.getcwd())

        if bep_file is None:
            print("Tests passed; no alert needed.")
            return

        args.bep_file = bep_file
        args.publish = True
    elif not args.bep_file:
        parser.error("BEP_FILE is required unless --cloudbuild is used")

    if not args.publish:
        report_failed_targets(args.bep_file)
        return

    build_id = os.environ.get("BUILD_ID")
    commit_sha = os.environ.get("COMMIT_SHA")
    project_id = os.environ.get("PROJECT_ID")
    location = os.environ.get("LOCATION")

    if not all((build_id, commit_sha, project_id, location)):
        parser.error(
            "BUILD_ID, COMMIT_SHA, PROJECT_ID and LOCATION must be set"
        )

    details = {
        "commit_sha": commit_sha,
        "build_id": build_id,
        "build_url": (
            "https://console.cloud.google.com/cloud-build/"
            "builds;region=%s/%s?project=%s"
            % (location, build_id, project_id)
        ),
    }

    if args.publish and not os.path.isfile(args.bep_file):
        print("WARNING: BEP file missing; reporting build failure without targets.")
        targets = []
    else:
        targets = failed_test_targets(args.bep_file)

    if args.dry_run:
        print("[dry run] Would publish alert:")
        print(format_failure_alert(details, targets))
        return

    report_to_github(details, targets)

if __name__ == "__main__":
    main()
