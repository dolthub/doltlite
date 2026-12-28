#!/usr/bin/env bash

doltlite_all_suites() {
  cat <<'EOF'
build_artifacts_guard_test.sh
engine_floor_test.sh
stock_skip_paths_test.sh
windows_suite_coverage_test.sh
frame_size_guard_test.sh
vc_stateful_schema_universe_test.sh
vc_stateful_merge_model_test.sh
doltlite_clustered_pk_pushdown.sh
feature_flags_stamp_test.sh
install_sh_layout_test.sh
homebrew_formula_test.sh
sqlite_compatibility_contract_test.sh
concurrency_contract_test.sh
storage_format_contract_test.sh
doltlite_parity.sh
doltlite_commit.sh
doltlite_commit_date.sh
doltlite_hashof_refs.sh
doltlite_creds.sh
doltlite_staging.sh
doltlite_clean.sh
doltlite_checkout_table_rebuild.sh
doltlite_real_encoding.sh
doltlite_drop_column_encoding.sh
doltlite_workspace.sh
doltlite_docs.sh
doltlite_engine_stats.sh
doltlite_tests.sh
doltlite_ignore.sh
doltlite_reserved.sh
doltlite_diff.sh
doltlite_reset.sh
doltlite_readonly_vc.sh
doltlite_missing_chunk_errors.sh
doltlite_stale_txn_vc.sh
doltlite_schema_version.sh
doltlite_vc_scan_refusal.sh
doltlite_vc_seal_refusal.sh
doltlite_zero_tail.sh
doltlite_branch.sh
doltlite_default_branch.sh
doltlite_upstream.sh
doltlite_commit_sign.sh
doltlite_store_identity.sh
doltlite_overflow.sh
doltlite_node_layout.sh
doltlite_table_numbers.sh
doltlite_table_identity.sh
doltlite_lazy_default.sh
doltlite_refs_map.sh
doltlite_catalog_map.sh
doltlite_commit_closure.sh
doltlite_conflict_store.sh
doltlite_conflict_seek.sh
doltlite_violation_seek.sh
doltlite_connect_branch.sh
doltlite_tag.sh
doltlite_merge.sh
doltlite_merge_status.sh
doltlite_status_pushdown.sh
doltlite_merge_index_conflict.sh
doltlite_merge_virtual_gen_index.sh
doltlite_merge_dual_add_index.sh
doltlite_merge_temp_shadow.sh
doltlite_merge_nocase_reindex.sh
doltlite_failed_merge_working_set.sh
doltlite_index_row_delta.sh
doltlite_index_vc_matrix.sh
doltlite_vtab_vc_matrix.sh
doltlite_vec1_vc.sh
doltlite_stats_merge.sh
large_merge_test.sh
doltlite_conflicts.sh
doltlite_conflict_rows.sh
doltlite_cherry_pick.sh
doltlite_revert_dirty.sh
doltlite_rebase.sh
doltlite_rebase_schema.sh
doltlite_open_branch.sh
doltlite_diff_table.sh
doltlite_diff_table_range.sh
doltlite_diff_stat_scale.sh
doltlite_history.sh
doltlite_log.sh
doltlite_at.sh
doltlite_schema_diff.sh
doltlite_schemas_scoped_ops.sh
doltlite_dolt_table_pushdown.sh
doltlite_persistence.sh
doltlite_attach_write_matrix.sh
doltlite_branding.sh
doltlite_memory_db.sh
doltlite_shared_memdb.sh
doltlite_gc.sh
doltlite_gc_commit_classify.sh
doltlite_gc_session_state.sh
doltlite_gc_history.sh
doltlite_vacuum.sh
doltlite_structural.sh
chunk_physical_dups_test.sh
chunker_boundary_golden.sh
doltlite_savepoint.sh
doltlite_rollback_durability.sh
doltlite_delete_or.sh
doltlite_autoinc_schema.sh
doltlite_autoinc_sequence_reset.sh
doltlite_rowid_branch_alloc.sh
doltlite_rowid_identity.sh
doltlite_pk_clustered_notnull.sh
doltlite_pk_clustered_rowid_readonly.sh
doltlite_rowid_returning.sh
doltlite_nocase_index.sh
doltlite_update_replace_trigger.sh
doltlite_unique_index_delete.sh
doltlite_trigger_visibility.sh
doltlite_stable_catalog_numbers.sh
doltlite_schema_merge.sh
doltlite_branch_gc_stress.sh
doltlite_unicode_blob.sh
doltlite_edge_cases.sh
doltlite_advanced.sh
doltlite_working_set.sh
doltlite_feature_deep.sh
doltlite_deep_history.sh
doltlite_checkpoint_perf.sh
doltlite_checkpoint_threshold_env.sh
doltlite_checkpoint_runs.sh
doltlite_perf.sh
doltlite_count_perf.sh
doltlite_demo.sh
doltlite_e2e.sh
doltlite_attach_sqlite.sh
doltlite_dbpage.sh
doltlite_dbstat.sh
doltlite_arm_correctness.sh
doltlite_open_sqlite_file.sh
doltlite_sqlite_file_oracle.sh
doltlite_sqlite_file_oracle_failure.sh
doltlite_open_nofollow.sh
doltlite_open_nofollow_link_test.sh
doltlite_readonly_directory.sh
doltlite_readonly_file_replacement.sh
doltlite_open_missing_path.sh
doltlite_relative_reopen.sh
doltlite_comparison.sh
doltlite_pragma_auto_vacuum.sh
doltlite_pragma_encoding.sh
doltlite_pragma_journal_mode.sh
doltlite_pragma_memory_journal_mode.sh
doltlite_pragma_page_count.sh
doltlite_pragma_query_only.sh
doltlite_pragma_user_version.sh
doltlite_pragma_wal_checkpoint.sh
doltlite_merge_ignore_corners.sh
doltlite_record_format.sh
doltlite_schema_cookie.sh
doltlite_writable_schema.sh
doltlite_snapshot_isolation.sh
doltlite_storage_locking.sh
doltlite_unknown_table_cursor.sh
doltlite_unknown_sql_function.sh
doltlite_behavior.sh
doltlite_branch_edge.sh
doltlite_diff_alter.sh
doltlite_gc_scale.sh
doltlite_index_prefix.sh
doltlite_index_fetch_pk_bytes.sh
doltlite_index_reverse_prefix_seek.sh
doltlite_txn_seek_visibility.sh
doltlite_txn_seek_prefix_contract.sh
doltlite_count_numeric_range.sh
doltlite_count_index_collation.sh
doltlite_row_count_estimate.sh
doltlite_regression_test_c.sh
review_regression_test.sh
EOF
}

doltlite_timing_suites() {
  cat <<'EOF'
large_merge_test.sh
doltlite_diff_stat_scale.sh
doltlite_branch_gc_stress.sh
doltlite_checkpoint_perf.sh
doltlite_perf.sh
doltlite_count_perf.sh
doltlite_gc_scale.sh
EOF
}

doltlite_coverage_suites() {
  local excluded
  excluded="$(doltlite_timing_suites)"
  while IFS= read -r suite; do
    if ! grep -Fqx "$suite" <<<"$excluded"; then
      echo "$suite"
    fi
  done < <(doltlite_all_suites)
}

# Everything the coverage set runs except suites that need artifacts the
# sanitizer build tarball does not carry (build guard, stock parity) or that
# the sanitizer job runs on its own (the C regression corpus).
doltlite_sanitizer_suites() {
  local excluded
  excluded="$(printf '%s\n' build_artifacts_guard_test.sh doltlite_parity.sh doltlite_regression_test_c.sh)"
  while IFS= read -r suite; do
    if ! grep -Fqx "$suite" <<<"$excluded"; then
      echo "$suite"
    fi
  done < <(doltlite_coverage_suites)
}

# Portable native suites. Unix-only stays off this list: nofollow (symlink
# semantics) and fork-based C tests. /tmp paths work on Windows CI via the
# D:\tmp junction in platform-test.yml.
doltlite_windows_suites() {
  cat <<'EOF'
build_artifacts_guard_test.sh
windows_suite_coverage_test.sh
frame_size_guard_test.sh
vc_stateful_schema_universe_test.sh
vc_stateful_merge_model_test.sh
sqlite_compatibility_contract_test.sh
concurrency_contract_test.sh
storage_format_contract_test.sh
doltlite_parity.sh
doltlite_commit.sh
doltlite_commit_date.sh
doltlite_commit_sign.sh
doltlite_hashof_refs.sh
doltlite_staging.sh
doltlite_clean.sh
doltlite_checkout_table_rebuild.sh
doltlite_real_encoding.sh
doltlite_drop_column_encoding.sh
doltlite_workspace.sh
doltlite_docs.sh
doltlite_engine_stats.sh
doltlite_tests.sh
doltlite_ignore.sh
doltlite_reserved.sh
doltlite_branch.sh
doltlite_open_branch.sh
doltlite_tag.sh
doltlite_merge.sh
doltlite_merge_status.sh
doltlite_status_pushdown.sh
doltlite_merge_virtual_gen_index.sh
doltlite_merge_dual_add_index.sh
doltlite_merge_temp_shadow.sh
doltlite_conflicts.sh
doltlite_diff_table.sh
doltlite_diff_table_range.sh
doltlite_schema_diff.sh
doltlite_schemas_scoped_ops.sh
doltlite_schema_merge.sh
doltlite_cherry_pick.sh
doltlite_revert_dirty.sh
doltlite_rebase.sh
doltlite_rebase_schema.sh
doltlite_conflict_rows.sh
doltlite_reset.sh
doltlite_readonly_vc.sh
doltlite_working_set.sh
doltlite_history.sh
doltlite_at.sh
doltlite_clustered_pk_pushdown.sh
doltlite_index_fetch_pk_bytes.sh
doltlite_gc.sh
doltlite_gc_session_state.sh
doltlite_gc_history.sh
doltlite_gc_scale.sh
doltlite_vacuum.sh
doltlite_memory_db.sh
doltlite_dbpage.sh
doltlite_dbstat.sh
doltlite_record_format.sh
doltlite_rollback_durability.sh
doltlite_savepoint.sh
doltlite_unique_index_delete.sh
doltlite_storage_locking.sh
doltlite_snapshot_isolation.sh
doltlite_txn_seek_visibility.sh
chunk_physical_dups_test.sh
chunker_boundary_golden.sh
doltlite_open_sqlite_file.sh
doltlite_sqlite_file_oracle.sh
doltlite_sqlite_file_oracle_failure.sh
doltlite_open_missing_path.sh
doltlite_relative_reopen.sh
doltlite_comparison.sh
doltlite_merge_ignore_corners.sh
doltlite_pragma_auto_vacuum.sh
doltlite_pragma_journal_mode.sh
doltlite_pragma_memory_journal_mode.sh
doltlite_pragma_page_count.sh
doltlite_pragma_query_only.sh
doltlite_pragma_user_version.sh
doltlite_pragma_wal_checkpoint.sh
doltlite_row_count_estimate.sh
doltlite_schema_cookie.sh
doltlite_unknown_sql_function.sh
doltlite_regression_test_c.sh
EOF
}
