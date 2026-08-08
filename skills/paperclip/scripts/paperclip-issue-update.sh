#!/usr/bin/env bash

set -euo pipefail

usage() {
  cat <<'EOF'
Usage:
  paperclip-issue-update.sh --issue-id ID [options] <<'MD'
  ...multiline comment body on stdin...
  MD

Updates a Paperclip issue via PATCH /api/issues/{issueId}. The comment body is
read from stdin (typically a heredoc) and JSON-encoded with jq so that literal
newlines and paragraph breaks survive intact instead of being smooshed onto one
line.

Required environment for live updates:
  PAPERCLIP_API_URL, PAPERCLIP_API_KEY, PAPERCLIP_RUN_ID

Options:
  --issue-id ID     Issue id to update (default: PAPERCLIP_TASK_ID)
  --status STATUS    New status (backlog|todo|in_progress|in_review|done|blocked|cancelled)
  --comment TEXT     Comment body inline instead of stdin
  --output FORMAT    markdown or json (default: markdown)
  --dry-run          Print the resolved request without calling the API
  --help, -h         Show this help

At least one of --status or a non-empty comment body must be provided.

Examples:
  scripts/paperclip-issue-update.sh --issue-id "$PAPERCLIP_TASK_ID" --status done <<'MD'
  Done

  - Fixed the newline-preserving issue update path
  - Verified the raw stored comment body keeps paragraph breaks
  MD

  scripts/paperclip-issue-update.sh --status in_progress --comment "Picking this up now."
EOF
}

require_command() {
  if ! command -v "$1" >/dev/null 2>&1; then
    printf 'Missing required command: %s\n' "$1" >&2
    exit 1
  fi
}

issue_id="${PAPERCLIP_TASK_ID:-}"
status=""
comment=""
comment_provided=0
output="markdown"
dry_run=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --issue-id)
      issue_id="${2:-}"
      shift 2
      ;;
    --status)
      status="${2:-}"
      shift 2
      ;;
    --comment)
      comment="${2:-}"
      comment_provided=1
      shift 2
      ;;
    --output)
      output="${2:-}"
      shift 2
      ;;
    --dry-run)
      dry_run=1
      shift
      ;;
    --help|-h)
      usage
      exit 0
      ;;
    *)
      printf 'Unknown argument: %s\n' "$1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

require_command curl
require_command jq

# Read the comment body from stdin when it was not passed inline and stdin is
# not an interactive terminal (i.e. a heredoc or pipe was supplied).
if [[ "$comment_provided" -eq 0 && ! -t 0 ]]; then
  comment="$(cat)"
  if [[ -n "$comment" ]]; then
    comment_provided=1
  fi
fi

if [[ -z "$issue_id" ]]; then
  printf 'Missing --issue-id (and PAPERCLIP_TASK_ID is unset).\n' >&2
  exit 2
fi

if [[ -z "$status" && "$comment_provided" -eq 0 ]]; then
  printf 'Nothing to update: provide --status and/or a comment body.\n' >&2
  exit 2
fi

# Build the JSON PATCH body with jq so literal newlines in the comment survive
# JSON encoding instead of collapsing onto a single line.
build_body() {
  local jq_args=(-n)
  local jq_filter="{}"
  if [[ -n "$status" ]]; then
    jq_args+=(--arg status "$status")
    jq_filter="$jq_filter + {status: \$status}"
  fi
  if [[ "$comment_provided" -eq 1 ]]; then
    jq_args+=(--arg comment "$comment")
    jq_filter="$jq_filter + {comment: \$comment}"
  fi
  jq "${jq_args[@]}" "$jq_filter"
}

body="$(build_body)"

# Normalize the API base the same way the skill's other curl examples do: strip
# a trailing slash and a trailing /api segment, then append /api. This works
# whether PAPERCLIP_API_URL already includes /api or not.
api_base="${PAPERCLIP_API_URL:-}"
api_base="${api_base%/}"
api_base="${api_base%/api}"

if [[ "$dry_run" -eq 1 ]]; then
  printf 'DRY RUN — would PATCH %s/api/issues/%s\n' "$api_base" "$issue_id"
  printf 'Body:\n%s\n' "$body"
  exit 0
fi

if [[ -z "${PAPERCLIP_API_URL:-}" || -z "${PAPERCLIP_API_KEY:-}" || -z "${PAPERCLIP_RUN_ID:-}" ]]; then
  printf 'Missing PAPERCLIP_API_URL, PAPERCLIP_API_KEY, or PAPERCLIP_RUN_ID.\n' >&2
  exit 1
fi

response_file="$(mktemp)"
trap 'rm -f "$response_file"' EXIT

http_code="$(
  curl -sS -X PATCH -w '%{http_code}' -o "$response_file" \
    -H "Content-Type: application/json" \
    -H "Authorization: Bearer $PAPERCLIP_API_KEY" \
    -H "X-Paperclip-Run-Id: $PAPERCLIP_RUN_ID" \
    -d "$body" \
    "$api_base/api/issues/$issue_id"
)"

if [[ "$http_code" -lt 200 || "$http_code" -ge 300 ]]; then
  printf 'Issue update failed (HTTP %s):\n' "$http_code" >&2
  cat "$response_file" >&2
  printf '\n' >&2
  exit 1
fi

if [[ "$output" == "json" ]]; then
  cat "$response_file"
  printf '\n'
else
  updated_status="$(jq -r '.status // empty' <"$response_file" 2>/dev/null || true)"
  printf 'Updated issue %s' "$issue_id"
  if [[ -n "$updated_status" ]]; then
    printf ' (status: %s)' "$updated_status"
  elif [[ -n "$status" ]]; then
    printf ' (status: %s)' "$status"
  fi
  printf '\n'
fi
