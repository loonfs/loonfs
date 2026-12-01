#!/bin/sh
# Usage: scripts/stress-write-path.sh [rounds [copies]] (defaults: 4, 6).
# Requires Cargo and Python 3, as provided by the Linux CI image.
# Builds once, then starts separate processes for every copy of each exact test.
# All copies start before any is awaited. Each test finishes before the next starts.
# No failed copy is retried. A failure reports its test, round, copy, error codes,
# and last 60 output lines. Full logs remain in the printed temporary directory.
# A missing, renamed, or ignored test fails the gate. Success removes the logs.
# Each selected test holds competing write-path work open: a fold, a compaction,
# a permit wait, or a maintenance round over a namespace. Tests that only repeat work are left out.

set -eu

ROUNDS=${1-4}
COPIES=${2-6}
if [ "$#" -gt 2 ]; then
    echo "usage: scripts/stress-write-path.sh [rounds [copies]]" >&2
    exit 2
fi
for count in "$ROUNDS" "$COPIES"; do
    case "$count" in
        ''|0*|*[!0-9]*)
            echo "rounds and copies must be positive decimal integers without leading zeros" >&2
            exit 2
            ;;
    esac
done

REPO_ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$REPO_ROOT"
RUN_DIR=$(mktemp -d "${TMPDIR:-/tmp}/loonfs-write-stress.XXXXXX")
PIDS=
cleanup() {
    status=$?
    trap - 0
    for pid in $PIDS; do
        kill "$pid" 2>/dev/null || :
    done
    for pid in $PIDS; do
        wait "$pid" 2>/dev/null || :
    done
    if [ "$status" -eq 0 ]; then
        rm -r "$RUN_DIR"
    else
        printf 'write stress logs: %s\n' "$RUN_DIR" >&2
    fi
    exit "$status"
}
trap cleanup 0
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

cargo build --locked --tests --bins \
    -p loonfs-cli -p loonfs -p loonfs-core -p loonfs-http -p loonfs-server \
    --features loonfs-core/test-support \
    --message-format=json-render-diagnostics >"$RUN_DIR/artifacts.jsonl"

python3 scripts/find-write-stress-binaries.py "$RUN_DIR"

cat >"$RUN_DIR/tests" <<'TESTS'
cli|output::ls_default_all_jsonl_and_cursor_obey_page_boundaries
runtime|publisher::tests::wal_folds_share_the_writer_concurrency_bound
runtime|publisher::tests::a_late_fold_does_not_republish_an_already_folded_tail
runtime|publisher::tests::successful_delete_waits_for_fold_before_evicting_the_namespace_publisher
runtime|publisher::tests::a_deletion_waiting_for_a_fold_permit_leaves_other_namespaces_committing
runtime|publisher::tests::deletion::a_deletion_folds_while_commits_continue_and_pauses_only_for_what_arrived
runtime|publisher::tests::deletion::a_deletion_whose_session_loses_its_epoch_at_the_pause_returns_writer_session_closed
runtime|publisher::tests::retention_advance::an_advance_publishes_the_floor_with_the_fold_of_what_arrived
runtime|publisher::tests::retention_advance::an_advance_whose_session_loses_its_epoch_at_the_pause_returns_writer_session_closed
runtime|publisher::tests::write_stop_wait::commits_waiting_at_the_write_stop_are_committed_in_arrival_order
runtime|publisher::tests::inline_writer::a_fold_that_leaves_the_tail_over_the_trigger_folds_again
runtime|publisher::tests::inline_writer::a_delayed_fold_callback_preserves_a_freshly_observed_tail
runtime|publisher::tests::basis_publications::a_fold_and_a_compaction_never_put_one_manifest_number
runtime|publisher::tests::basis_publications::a_new_sessions_claim_comes_before_its_lane_items
runtime|publisher::tests::basis_publications::a_window_change_and_an_extension_entry_take_their_turns_with_a_fold
runtime|publisher::tests::basis_publications::the_writers_snapshot_is_not_refused_by_its_own_window_change
runtime|publisher::tests::basis_publications::a_commit_is_acknowledged_while_a_lane_items_put_is_in_flight
runtime|publisher::tests::basis_publications::an_advance_a_deletion_and_commits_finish_beside_a_fold
runtime|publisher::tests::basis_publications::a_fold_writes_its_segments_once_whatever_publishes_before_its_turn
runtime|publisher::tests::inline_writer::the_fold_trigger_waits_for_the_reloaded_tail_after_an_unknown_outcome
runtime|publisher::tests::session_compaction::a_session_streaming_compaction_survives_its_own_next_fold
runtime|publisher::tests::session_compaction::closing_a_session_cancels_its_compaction_and_returns
runtime|publisher::tests::session_compaction::shutdown_drains_session_compactions
runtime|publisher::tests::session_compaction::a_runtime_runs_no_more_compactions_at_once_than_its_compaction_limit
runtime|publisher::tests::session_compaction::closing_a_session_does_not_wait_for_another_sessions_compaction
runtime|execution_budget::tests::runtimes_sharing_a_budget_never_exceed_its_limits
runtime|execution_budget::tests::an_idle_runtime_strands_no_capacity
runtime|execution_budget::tests::shutting_down_one_runtime_leaves_the_budget_usable
runtime|execution_budget::tests::admitted_bytes_are_shared_and_refunded
runtime|execution_budget::tests::one_namespace_id_in_two_stores_is_charged_separately
runtime|publisher::tests::snapshot_folds::creations_wait_for_a_fold_permit_when_they_fold
runtime|publisher::tests::snapshot_folds::creations_started_together_fold_one_at_a_time_at_a_limit_of_one
runtime|publisher::tests::snapshot_folds::dropped_creations_return_their_fold_permits
http|scheduler::tests::a_parked_namespace_does_not_hold_up_later_pages
http|scheduler::tests::a_listing_failure_on_a_later_page_lets_started_namespaces_finish_and_fails_the_round
TESTS

test_count=0
while IFS='|' read -r target test; do
    binary=$(cat "$RUN_DIR/$target")
    if ! "$binary" --list --exact "$test" >"$RUN_DIR/list" 2>&1 ||
        ! grep -Fx "$test: test" "$RUN_DIR/list" >/dev/null; then
        printf 'missing stress test: %s (%s)\n' "$test" "$target" >&2
        cat "$RUN_DIR/list" >&2
        exit 1
    fi
    test_count=$((test_count + 1))
done <"$RUN_DIR/tests"

report_failure() {
    printf 'FAIL: %s round %s/%s copy %s/%s (exit %s)\n' \
        "$test" "$round" "$ROUNDS" "$copy" "$COPIES" "$copy_status" >&2
    python3 scripts/list-log-error-codes.py "$log" >&2
    tail -n 60 "$log" >&2
}

round=1
while [ "$round" -le "$ROUNDS" ]; do
    test_index=0
    while IFS='|' read -r target test; do
        test_index=$((test_index + 1))
        binary=$(cat "$RUN_DIR/$target")
        printf 'write stress: round %s/%s, %s copies of %s\n' \
            "$round" "$ROUNDS" "$COPIES" "$test"
        PIDS=
        copy=1
        while [ "$copy" -le "$COPIES" ]; do
            log="$RUN_DIR/round-$round-test-$test_index-copy-$copy.log"
            "$binary" --exact "$test" --test-threads=1 --nocapture >"$log" 2>&1 &
            PIDS="$PIDS $!"
            copy=$((copy + 1))
        done
        failed=0
        copy=1
        for pid in $PIDS; do
            log="$RUN_DIR/round-$round-test-$test_index-copy-$copy.log"
            copy_status=0
            wait "$pid" || copy_status=$?
            if [ "$copy_status" -ne 0 ] ||
                ! grep -F 'test result: ok. 1 passed; 0 failed; 0 ignored;' "$log" >/dev/null; then
                report_failure
                failed=1
            fi
            copy=$((copy + 1))
        done
        PIDS=
        [ "$failed" -eq 0 ] || exit 1
    done <"$RUN_DIR/tests"
    round=$((round + 1))
done
printf 'write stress passed: %s tests x %s rounds x %s copies = %s successful runs\n' \
    "$test_count" "$ROUNDS" "$COPIES" "$((test_count * ROUNDS * COPIES))"
