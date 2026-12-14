#!/usr/bin/env python3
"""Extract failed Bazel test targets from Cloud Build logs."""

from datetime import datetime, timedelta, timezone
import argparse
import json
import logging
import os
import re
import urllib.parse
import urllib.request

FAILED_TEST_PATTERN = re.compile(
    r'^\s*(?:Step #\d+ - "[^"]+":\s*)?'
    r'(//[^\s]+)\s+(FAILED|TIMEOUT)\s+in\s+[\d.]+s\b'
)


def failed_test_targets(log_text):
    """Return unique failed Bazel test targets."""
    return sorted({
        match.group(1)
        for line in log_text.splitlines()
        if (match := FAILED_TEST_PATTERN.search(line))
    })

def issue_title(target):
    """Return the standard failure tracker issue title for a Bazel target."""
    return f"[Post-submit failure] {target}"

def report_marker(build_id, target):
    """Return a stable identifier for a build and Bazel target."""
    return f"post-submit:{build_id}:{target}"

def plan_issue_actions(targets, existing_issues, build_id=None):
    """Plan issue creation or updates without calling failure tracker."""
    open_issues = {
        issue["title"]: issue
        for issue in existing_issues
        if issue.get("status") == "OPEN"
        and issue.get("component_id") == 2240089
    }

    actions = []

    for target in sorted(set(targets)):
        title = issue_title(target)
        existing = open_issues.get(title)

        if existing and build_id is not None:
            marker = report_marker(build_id, target)
            reported = existing.get("reported_markers", [])

            if marker in reported:
                continue
        if existing:
            actions.append({
                "action": "update",
                "target": target,
                "issue_id": existing["id"],
            })
        else:
            actions.append({
                "action": "create",
                "target": target,
                "title": title,
                "component_id": 2240089,
            })

    return actions

def cloud_logging_filter(build_id):
    """Return the Cloud Logging filter for one Cloud Build."""
    if not re.fullmatch(r"[a-fA-F0-9-]{36}", build_id):
        raise ValueError("Invalid Cloud Build ID")

    return (
        'logName="projects/dataform-open-source/logs/cloudbuild" '
        'resource.type="build" '
        f'resource.labels.build_id="{build_id}"'
    )

def get_build_logs(build_id, access_token):
    """Fetch Cloud Build log entries using Cloud Logging REST API."""
    url = "https://logging.googleapis.com/v2/entries:list"
    page_token = None
    entries = []
    seen_tokens = set()
    max_pages = 50

    for _ in range(max_pages):
        body = {
            "resourceNames": ["projects/dataform-open-source"],
            "filter": cloud_logging_filter(build_id),
            "orderBy": "timestamp asc",
            "pageSize": 1000,
        }

        if page_token:
            body["pageToken"] = page_token

        request = urllib.request.Request(
            url,
            data=json.dumps(body).encode("utf-8"),
            headers={
                "Authorization": "Bearer " + access_token,
                "Content-Type": "application/json",
            },
            method="POST",
        )

        with urllib.request.urlopen(request, timeout=60) as response:
            result = json.load(response)

        if not isinstance(result, dict):
            raise ValueError("Invalid Cloud Logging API response")

        page_entries = result.get("entries", [])

        if not isinstance(page_entries, list):
            raise ValueError("Invalid Cloud Logging API response")

        if not all(isinstance(entry, dict) for entry in page_entries):
            raise ValueError("Invalid Cloud Logging API response")

        entries.extend(page_entries)

        page_token = result.get("nextPageToken")
        if not page_token:
            break

        if page_token in seen_tokens:
            raise RuntimeError("Repeated Cloud Logging page token")

        seen_tokens.add(page_token)
    else:
        raise RuntimeError("Cloud Logging pagination limit exceeded")

    entries.sort(key=lambda entry: entry.get("timestamp", ""))

    return "\n".join(
        entry["textPayload"]
        for entry in entries
        if isinstance(entry.get("textPayload"), str)
    )

def is_failed_post_submit_build(build, trigger_id):
    """Check whether the build failed in the tests step on main."""
    if build.get("buildTriggerId") != trigger_id:
        return False

    if build.get("substitutions", {}).get("BRANCH_NAME") != "main":
        return False

    if build.get("status") not in ("FAILURE", "TIMEOUT"):
        return False

    return any(
        step.get("id") == "tests"
        and step.get("status") in ("FAILURE", "TIMEOUT")
        for step in build.get("steps", [])
    )

def get_builds(access_token, since=None):
    """Fetch Cloud Build records, handling pagination."""
    url = (
        "https://cloudbuild.googleapis.com/v1/projects/"
        "dataform-open-source/locations/us-central1/builds"
    )
    builds = []
    page_token = None
    seen_tokens = set()
    max_pages = 50

    for _ in range(max_pages):
        params = {"pageSize": 100}

        if since is not None:
            params["filter"] = 'create_time > "%s"' % (
                since.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
            )

        if page_token:
            params["pageToken"] = page_token

        request = urllib.request.Request(
            url + "?" + urllib.parse.urlencode(params),
            headers={
                "Authorization": "Bearer " + access_token,
                "Accept": "application/json",
            },
        )

        with urllib.request.urlopen(request, timeout=60) as response:
            result = json.load(response)

        if not isinstance(result, dict):
            raise ValueError("Invalid Cloud Build API response")

        page_builds = result.get("builds", [])

        if not isinstance(page_builds, list):
            raise ValueError("Invalid Cloud Build API response")

        if not all(isinstance(build, dict) for build in page_builds):
            raise ValueError("Invalid Cloud Build API response")

        builds.extend(page_builds)

        page_token = result.get("nextPageToken")
        if not page_token:
            return builds

        if page_token in seen_tokens:
            raise RuntimeError("Repeated Cloud Build page token")

        seen_tokens.add(page_token)

    raise RuntimeError("Cloud Build pagination limit exceeded")

def detect_failures(builds, trigger_id, fetch_logs):
    """Detect failed Bazel targets without accessing an issue tracker."""
    failures = []
    seen_build_ids = set()

    for build in builds:
        if not is_failed_post_submit_build(build, trigger_id):
            continue

        build_id = build["id"]
        if build_id in seen_build_ids:
            continue

        seen_build_ids.add(build_id)
        targets = failed_test_targets(fetch_logs(build_id))

        if not targets:
            logging.warning(
                "No failed Bazel targets found for build %s",
                build_id,
            )
            failures.append({
                "build_id": build_id,
                "status": "unresolved",
                "reason": "no_failed_targets_detected",
            })
            continue

        for target in targets:
            failures.append({
                "build_id": build_id,
                "target": target,
                "marker": report_marker(build_id, target),
            })

    return failures

def scan_builds(builds, trigger_id, fetch_logs, fetch_issues):
    """Prepare failure tracking actions without publishing anything."""
    actions = []

    failures = detect_failures(builds, trigger_id, fetch_logs)
    failures_by_build = {}

    for failure in failures:
        if failure.get("status") == "unresolved":
            continue

        build_id = failure["build_id"]
        failures_by_build.setdefault(build_id, []).append(failure)

    for build_id, build_failures in failures_by_build.items():
        targets = [failure["target"] for failure in build_failures]
        existing_issues = fetch_issues(targets)

        planned = plan_issue_actions(
            targets,
            existing_issues,
            build_id=build_id,
        )

        for action in planned:
            actions.append({
                **action,
                "build_id": build_id,
                "marker": report_marker(build_id, action["target"]),
            })

    return actions

def scan_start_time(hours=24, now=None):
    """Return the UTC start time for the scan window."""
    if not isinstance(hours, int) or isinstance(hours, bool) or hours < 1 or hours > 168:
        raise ValueError("Scan window must be between 1 and 168 hours")

    if now is None:
        now = datetime.now(timezone.utc)

    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("Current time must include a timezone")

    return now.astimezone(timezone.utc) - timedelta(hours=hours)

def run_scan(access_token, trigger_id, fetch_issues, hours=24):
    """Run one read-only scan and return planned tracking actions."""
    since = scan_start_time(hours=hours)
    builds = get_builds(access_token, since=since)

    return scan_builds(
        builds,
        trigger_id,
        fetch_logs=lambda build_id: get_build_logs(
            build_id, access_token
        ),
        fetch_issues=fetch_issues,
    )

def get_access_token():
    """Read the access token provided by the execution environment."""
    token = os.environ.get("CLOUD_BUILD_ACCESS_TOKEN")

    if not token:
        raise RuntimeError("Cloud Build access token is unavailable")

    return token

def run_detection(access_token, trigger_id, hours=24):
    """Detect failures using Cloud Build and Cloud Logging."""
    since = scan_start_time(hours=hours)
    builds = get_builds(access_token, since=since)

    return detect_failures(
        builds,
        trigger_id,
        fetch_logs=lambda build_id: get_build_logs(
            build_id, access_token
        ),
    )

def main():
    parser = argparse.ArgumentParser(
        description="Prepare post-submit test failure reports."
    )
    parser.add_argument("--trigger-id", required=True)
    parser.add_argument("--hours", type=int, default=24)
    parser.add_argument(
        "--scan",
        action="store_true",
        help="Read Cloud Build and Cloud Logging; output JSON without publishing.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate configuration without accessing external APIs.",
    )

    args = parser.parse_args()

    if args.scan and args.dry_run:
        parser.error("Choose either --scan or --dry-run")

    if not args.scan and not args.dry_run:
        parser.error("Specify --scan or --dry-run")
    try:
        scan_start_time(hours=args.hours)
    except ValueError as exc:
        parser.error(str(exc))

    if args.dry_run:
        print("Dry-run configuration validated.")
        print("Trigger ID:", args.trigger_id)
        print("Scan window:", args.hours, "hours")
        return

    try:
        token = get_access_token()
        failures = run_detection(token, args.trigger_id, hours=args.hours)
    except Exception:
        logging.error(
            "Read-only scan failed. Check API access and service permissions."
        )
        raise SystemExit(1)

    print(json.dumps(failures, indent=2))


if __name__ == "__main__":
    main()
