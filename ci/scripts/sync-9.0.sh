#!/usr/bin/env bash
#
# Cherry-picks commits onto the 9.0 branch that it is missing from main.
#
# A commit is skipped when the PR that merged it has a companion PR against
# 9.0 titled "[9.0] <same title>", since the companion carries the port.
#
# When a cherry-pick conflicts, the commits before it are pushed, an issue
# labelled 9.0-cherry-pick is opened, and nothing more is cherry-picked until
# that issue is closed.
#
# Environment:
#   REMOTE               git remote holding main and 9.0, e.g. origin
#   GH_REPO              owner/repo for PR and issue lookups
#   ASSIGNEE             GitHub user to assign the conflict issue to
#   GITHUB_STEP_SUMMARY  optional; the report is also appended here

set -o errexit -o nounset -o pipefail

release_branch=9.0
label=9.0-cherry-pick
main_ref=$REMOTE/main                # e.g. "origin/main"
release_ref=$REMOTE/$release_branch  # e.g. "origin/9.0"
max_push_attempts=3
tmp=$(mktemp -d)

# Append content to the job's output as it will be displayed in the GitHub UI.
report() {
    tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
}

trim() {
    sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//'
}

# Commits on 9.0 carry a "(cherry picked from commit <sha>)" line for each
# commit on main that has been cherry-picked or skipped. Comparing patches is
# not enough: a copy whose surrounding lines differ on 9.0 has a different
# patch, and a skipped commit has no copy at all.
marked_commits() {
    git log --format=%B "$main_ref..$release_ref" |
        sed -n 's/^(cherry picked from commit \([0-9a-f]\{40\}\))$/\1/p'
}

# Commits on main that are not on 9.0 yet, oldest first.
pending_commits() {
    marked_commits > "$tmp/marked"
    git log --cherry-pick --right-only --no-merges --reverse --format=%H \
        "$release_ref...$main_ref" |
        grep -vxFf "$tmp/marked" || [ $? -eq 1 ]
}

# Records on 9.0 that a commit was skipped, so later runs do not consider it.
mark_skipped() {
    git commit --quiet --allow-empty \
        -m "Leave $(git rev-parse --short "$1") off $release_branch" \
        -m "$2" -m "(cherry picked from commit $1)"
}

# Prints "<number> <title>" of the PR that merged a commit into main, or
# nothing for a commit pushed without a PR.
merged_pr() {
    gh api "repos/$GH_REPO/commits/$1/pulls" --jq '
        map(select(.base.ref == "main" and .merged_at != null))
        | first | select(.) | "\(.number) \(.title)"'
}

release_prs=$(gh pr list --repo "$GH_REPO" --base "$release_branch" \
    --state all --limit 1000 --json number,title,state,url)

# Prints the URL of the open or merged PR against 9.0 titled "[9.0]" followed
# by the given title, if there is one.
companion_pr() {
    jq -r --arg prefix "[$release_branch]" --arg title "$1" '
        def trim: sub("^\\s+"; "") | sub("\\s+$"; "");
        map(select(.state != "CLOSED"
                   and (.title | trim | startswith($prefix))
                   and (.title | trim | ltrimstr($prefix) | ltrimstr(" ")) == $title))
        | first | .url // empty' <<< "$release_prs"
}

open_issue() {
    gh issue list --repo "$GH_REPO" --label "$label" --state open \
        --json url --jq 'first | .url // empty'
}

describe() {
    git log -1 --format='`%h` %s' "$1"
}

blocking_issue=$(open_issue)
if [ -n "$blocking_issue" ]; then
    commits=$(pending_commits)
    {
        echo "Not cherry-picking onto \`$release_branch\` while $blocking_issue is open."
        echo "Commits waiting to be cherry-picked or skipped:"
        echo
        for sha in $commits; do
            echo "- $(describe "$sha")"
        done
    } > "$tmp/comment.md"
    gh issue comment "$blocking_issue" --repo "$GH_REPO" --body-file "$tmp/comment.md"
    report < "$tmp/comment.md"
    exit 0
fi

# Cherry-picks the pending commits onto a detached HEAD at 9.0, stopping at the
# first conflict. Sets conflict_sha, conflict_pr and conflict_files when it
# stops, and appends a line per commit to log.
pick_pending() {
    local commits sha pr title companion

    conflict_sha=
    conflict_pr=
    conflict_files=
    log=
    commits=$(pending_commits)
    git checkout --quiet --detach "$release_ref"

    for sha in $commits; do
        pr=$(merged_pr "$sha")
        if [ -n "$pr" ]; then
            title=$(cut -d' ' -f2- <<< "$pr" | trim)
            companion=$(companion_pr "$title")
            if [ -n "$companion" ]; then
                mark_skipped "$sha" "$companion ports it."
                log+="- Skipped $(describe "$sha"); $companion ports it"$'\n'
                continue
            fi
        fi

        if git cherry-pick -x "$sha" > /dev/null 2>&1; then
            log+="- Cherry-picked $(describe "$sha")"$'\n'
            continue
        fi

        # A commit whose changes 9.0 already has, though with a different
        # patch, stops the cherry-pick as empty rather than conflicting.
        if [ -z "$(git ls-files --unmerged)" ] && git diff --cached --quiet; then
            git cherry-pick --skip
            mark_skipped "$sha" "$release_branch already has its changes."
            log+="- Skipped $(describe "$sha"); \`$release_branch\` already has it"$'\n'
            continue
        fi

        conflict_sha=$sha
        conflict_pr=${pr%% *}
        conflict_files=$(git diff --name-only --diff-filter=U)
        git cherry-pick --abort
        return
    done
}

# A push loses the race when 9.0 moves after the fetch, so start over from the
# new 9.0.
attempt=1
while :; do
    pick_pending
    if [ "$(git rev-parse HEAD)" = "$(git rev-parse "$release_ref")" ] ||
        git push --quiet "$REMOTE" "HEAD:refs/heads/$release_branch"; then
        break
    fi
    if [ "$attempt" -ge "$max_push_attempts" ]; then
        echo "::error::Could not push to $release_branch after $attempt attempts"
        exit 1
    fi
    attempt=$((attempt + 1))
    git fetch --quiet "$REMOTE"
done

if [ -n "$log" ]; then
    report <<< "$log"
fi

if [ -z "$conflict_sha" ]; then
    echo "\`$release_branch\` has every commit on main, apart from skipped ones." | report
    exit 0
fi

short=$(git rev-parse --short "$conflict_sha")
issue_title="[$release_branch] cherry-pick of $short${conflict_pr:+ (#$conflict_pr)} failed"
{
    echo "Cherry-picking $(describe "$conflict_sha")${conflict_pr:+ from #$conflict_pr} onto \`$release_branch\` conflicts in:"
    echo
    sed 's/.*/- `&`/' <<< "$conflict_files"
    echo
    echo "The commits on main before it have been cherry-picked. Nothing more is"
    echo "cherry-picked until this issue is closed."
    echo
    echo "To cherry-pick it by hand:"
    echo
    echo '```'
    echo "git fetch origin"
    echo "git switch --detach origin/$release_branch"
    echo "git cherry-pick -x $conflict_sha"
    echo "# resolve the conflicts"
    echo "git cherry-pick --continue"
    echo "git push origin HEAD:$release_branch"
    echo '```'
    echo
    echo "Keep the \`-x\`: its \"(cherry picked from commit ...)\" line is how"
    echo "the bot knows the commit is on \`$release_branch\`. To leave the commit"
    echo "off \`$release_branch\` instead, push an empty commit carrying that line:"
    echo
    echo '```'
    echo "git commit --allow-empty -m \"Leave $short off $release_branch\" -m \"(cherry picked from commit $conflict_sha)\""
    echo '```'
    echo
    echo "Then close this issue and run the \"Sync 9.0\" workflow, or wait"
    echo "for the next push to main."
} > "$tmp/issue.md"

if [ -z "$(open_issue)" ]; then
    gh label create "$label" --repo "$GH_REPO" --force \
        --description "Cherry-picking main onto $release_branch is stopped" > /dev/null
    issue=$(gh issue create --repo "$GH_REPO" --title "$issue_title" \
        --label "$label" --assignee "$ASSIGNEE" --body-file "$tmp/issue.md")
    echo "Opened $issue" | report
fi
report < "$tmp/issue.md"

echo "::error::Cherry-picking $short onto $release_branch conflicts; see the issue labelled $label"
exit 1
