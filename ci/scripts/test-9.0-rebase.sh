#!/usr/bin/env bash
#
# Fails a PR into main whose changes do not apply cleanly on top of the 9.0
# branch, unless a companion PR against 9.0 titled "[9.0] <same title>"
# carries the port.
#
# Environment:
#   REMOTE               git remote holding main and 9.0, e.g. origin
#   HEAD_SHA             head commit of the PR
#   PR_TITLE             title of the PR
#   GH_REPO              owner/repo to search for the companion PR
#   GITHUB_STEP_SUMMARY  optional; the report is also appended here

set -o errexit -o nounset -o pipefail

release_branch=9.0
main_ref=$REMOTE/main                # e.g. "origin/main"
release_ref=$REMOTE/$release_branch  # e.g. "origin/9.0"

# Append content to the check's output as it will be displayed in the GitHub UI.
report() {
    tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
}

trim() {
    sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//'
}

# Replay only the PR's own commits, as a rebase would. Merging the PR head
# instead could also bring in commits from main that are not yet applied to
# 9.0, and wrongfully blame this PR for their conflicts.
fork_point=$(git merge-base "$main_ref" "$HEAD_SHA")

status=0
conflicts=$(git merge-tree --write-tree --name-only --no-messages \
    --merge-base="$fork_point" "$release_ref" "$HEAD_SHA") || status=$?

if [ "$status" -eq 0 ]; then
    echo "This PR applies cleanly on top of \`$release_branch\`." | report
    exit 0
elif [ "$status" -ne 1 ]; then
    echo "::error::git merge-tree failed with status $status"
    exit "$status"
fi

# Capture the conflicting files. The first line is the tree id; the conflicting
# files follow.
conflicted_files=$(tail -n +2 <<< "$conflicts" | sed '/^$/d')

# A conflict is fine as long as there is a companion PR that ports the changes
# directly to 9.0. See if such a PR exists. Its title is expected to have a
# "[9.0]" prefix followed by this PR's title verbatim.
title=$(trim <<< "$PR_TITLE")
expected_title="[$release_branch] $title"

companion=$(gh pr list --repo "$GH_REPO" --base "$release_branch" \
    --state all --limit 1000 --json number,title,state,url |
    jq -r --arg prefix "[$release_branch]" --arg title "$title" '
        def trim: sub("^\\s+"; "") | sub("\\s+$"; "");
        map(select(.state != "CLOSED"
                   and (.title | trim | startswith($prefix))
                   and (.title | trim | ltrimstr($prefix) | ltrimstr(" ")) == $title))
        | first | .url // empty')

if [ -n "$companion" ]; then
    echo "Found a companion PR, disregarding conflicts: $companion" | report
    exit 0
fi

{
    echo "This PR does not apply cleanly on top of \`$release_branch\`. Conflicting files:"
    echo
    sed 's/.*/- `&`/' <<< "$conflicted_files"
    echo
    echo "Open a PR against \`$release_branch\` that ports this change, titled exactly:"
    echo
    echo '```'
    echo "$expected_title"
    echo '```'
    echo
    echo "Then re-run this job."
} | report

echo "::error::Conflicts with $release_branch; open a PR titled \"$expected_title\" against $release_branch, then re-run this job."
exit 1
