# SPDX-FileCopyrightText: 2026 Blackcat Informatics® Inc. <paudley@blackcatinformatics.ca>
# SPDX-License-Identifier: MIT OR Apache-2.0 OR MulanPSL-2.0

.DEFAULT_GOAL := check
.PHONY: test-long all check check-compile precommit hook-check tools-check fmt fmt-check lint test check-shipped census census-cross census-check census-tool-check install-census install-hooks build-runtime install-bin install-ship-files

all: check

# Tests open completed inputs and claim files with symlink refusal, so the
# scratch root they run under must not itself contain a symlink. The managed
# cargo wrapper takes its TMPDIR from STAGE_CARGO_TMPDIR; resolve it here.
export STAGE_CARGO_TMPDIR := $(shell realpath -m "$${STAGE_CARGO_TMPDIR:-/bt}")

# Two gates. `precommit` is what the pre-commit hook runs: tool presence,
# formatting and the release clippy over all targets; no tests and no cargo
# lock. `check` is the full gate; its check-compile stage runs hook-check, so a checkout
# without the hook cannot pass silently. It must pass on a change's head before merge.
precommit: tools-check fmt-check lint
# Each stage runs as its own make invocation under tools/gate-stage.sh, which prints one
# `gate-stage:` line with its UTC start and end, wall seconds and exit status. Stages run in order.
check:
	@tools/gate-stage.sh cheap-checks $(MAKE) --no-print-directory cheap-checks
	@tools/gate-stage.sh check-compile $(MAKE) --no-print-directory check-compile
	@tools/gate-stage.sh test $(MAKE) --no-print-directory test
# Stages that need no build run first, so a failure in them is reported before any build is admitted.
cheap-checks: census-check fmt-check deploy-test
check-compile: hook-check tools-check lint check-shipped

hook-check:
	@cmd="$$(git config --local --get hook.sparrow-verify.command)"; \
	test "$$cmd" = 'make precommit' || { echo "error: the pre-commit hook command is '$${cmd:-unset}', expected 'make precommit'; run 'make install-hooks'"; exit 1; }
	@git hook list pre-commit | grep -qx sparrow-verify || { echo "error: the sparrow-verify pre-commit hook is not enabled in this checkout; run 'make install-hooks'"; exit 1; }

# Select both executable artifacts explicitly after verification hooks. Some
# managed Cargo targets may republish unselected artifacts from another lease.
build-runtime: tools-check
	cargo build --locked --release -p sparrow-access -p sparrow-server --bins

# Keep the deployed images and lexicons in ./bin under revision-qualified names
# (tools/install-bin.sh); deploy/install.sh installs from there.
install-bin: tools-check
	@git diff --quiet HEAD -- || { echo "error: commit first; ./bin names images for HEAD"; exit 1; }
	cargo build --locked --profile image -p sparrow-access -p sparrow-server -p sparrow-ship --bins --example recovery --example stamp
	tools/install-bin.sh

tools-check:
	@command -v cargo >/dev/null || { echo "error: cargo is required (Rust 1.101.0 or newer)"; exit 1; }
	@command -v git >/dev/null || { echo "error: git is required for the pinned PurRDF scan"; exit 1; }
	@command -v tar >/dev/null || { echo "error: tar is required for the pinned PurRDF scan"; exit 1; }
	@command -v python3 >/dev/null && python3 -c 'import tomllib' 2>/dev/null || { echo "error: python3 3.11 or newer (tomllib) is required for tools/purrdf-lexicons.sh"; exit 1; }
	@command -v capnp >/dev/null || { echo "error: capnp is required to compile the typed RPC schema"; exit 1; }

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all --check

lint:
	cargo clippy --locked --release --workspace --all-targets -- -D warnings

# The examples are not built here: they hold no test, and the lint stage checks them. --tests leaves the
# documentation tests out, so they run in a second step.
test:
	cargo test --locked --release --workspace --tests
	cargo test --locked --release --workspace --doc

# The gate's test run without its documentation tests, with each test's duration printed on its
# result line. Requires a nightly toolchain as the default (libtest's -Z unstable-options --report-time).
test-timed:
	cargo test --locked --release --workspace --tests -- -Zunstable-options --report-time

# Tests excluded from make check for their run time. Each runs by its exact name, once per
# change to its behaviour; make test-long runs them all.
test-long:
	@set -e; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::rdf_record_view_charges_a_large_raw_record_row_by_its_measured_length; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::split_raw_document_reads_back_exactly_and_both_expires_and_evicts; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::oversized_documents_keep_bytes_with_declared_projection_limits_or_nonapplicability; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::source_time_registry_has_an_exact_admission_ceiling; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::event_batch_from_a_source_past_the_mapping_ceiling_is_taken_and_counted; \
	cargo test --locked --release -p sparrow-rpc-tests --test rpc_query -- --ignored --exact large_json_disk_pages_share_tcp_unix_cli_mcp_and_typed_limits; \
	cargo test --locked --release -p sparrow-rpc-tests --test rpc_query -- --ignored --exact cli_ingest_resumes_ordered_parts_and_keeps_ordinary_receipts; \
	cargo test --locked --release -p sparrow-rpc-tests --test rpc_query -- --ignored --exact over_bound_non_line_consume_file_is_taken_as_opaque_parts; \
	cargo test --locked --release -p sparrow-rpc-tests --test rpc_query -- --ignored --exact cli_ingest_reoffers_a_reclaimed_part_and_preserves_its_certified_prefix ; \
	cargo test --locked --release -p sparrow-rpc-tests --test rpc_producer -- --ignored --exact direct_promises_and_mcp_notifications_cancel_captures_without_closing_the_session; \
	cargo test --locked --release -p sparrow-rpc-tests --test rpc_producer -- --ignored --exact typed_upload_resumes_chunks_and_native_preparation_after_daemon_crashes; \
	cargo test --locked --release -p sparrow-rpc-tests --test rpc_wire -- --ignored --exact a_full_source_mapping_registry_still_takes_a_batch_and_status_names_the_source; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::pressure_recovers_real_native_bytes_and_retries_without_ballast_removal; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::pins_are_admitted_on_the_joint_pin_capture_charge; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::oversized_line_splits_and_preserves_neighboring_records; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::an_input_bound_refusal_is_not_retryable_while_occupancy_stays_retryable; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::retained_tail_ranges_follow_pins_and_upgrade_without_resurrecting_retired_bytes; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::table_rewrite_resumes_after_reopen_and_runs_once; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::rdf_scope_charges_admitted_catalog_bodies_and_keeps_large_occurrence_counts; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::cancelling_background_work_after_the_final_flush_loses_no_acknowledged_record; \
	cargo test --locked --release -p sparrow-server --lib -- --ignored --exact maintenance::tests::an_import_slot_is_freed_by_a_wake_and_not_by_the_interval; \
	cargo test --locked --release -p sparrow-rpc-tests --test rpc_wire -- --ignored --exact remote_agent_adapters_share_all_query_and_mutation_paths_and_report_connection_failure; \
	cargo test --locked --release -p sparrow-archive --test archive -- --ignored --exact extract_writes_an_artifact_above_the_former_ingest_limit_byte_for_byte; \
	cargo test --locked --release -p sparrow-core --test suite -- --ignored --exact storage::retired_claims_pass_the_old_cap_free_journal_slots_and_stop_only_at_the_bound; \
	cargo test --locked --release -p sparrow-rpc-tests --test rpc_ingest -- --ignored --exact unix_and_tcp_admission_isolate_each_other_and_expire_silent_peers; \
	cargo test --locked --release -p sparrow-rpc-tests --test rpc_query -- --ignored --exact a_consume_file_above_the_metadata_record_ceiling_publishes_ordered_parts

# Shell tests of the deploy scripts. Each runs in staging mode or without host state.
deploy-test:
	@for t in deploy/tests/*.sh; do bash "$$t" || { echo "error: $$t failed"; exit 1; }; done

# The workspace gates unify features, so sparrow-core's test-support feature is on in them and
# hides warnings a shipped build hits. Check each shipped crate on its own, one cargo invocation
# per crate so no other package's features unify in, with warnings denied and no test-support.
check-shipped:
	cargo clippy --locked --release -p sparrow-access --lib --bins -- -D warnings
	cargo clippy --locked --release -p sparrow-limits --lib -- -D warnings
	cargo clippy --locked --release -p sparrow-core --lib -- -D warnings
	cargo clippy --locked --release -p sparrow-client --lib -- -D warnings
	cargo clippy --locked --release -p sparrow-server --lib --bins -- -D warnings

CENSUS_VERSION := 0.10.1
CENSUS := cargo-raf-census --workspace "$(CURDIR)"
CENSUS_PIN := --reference-pin-file registry/compatibility.toml --reference-pin-key supplier.purrdf.git_revision
CENSUS_REPOSITORY = $$(python3 -c 'import tomllib; print(tomllib.load(open("registry/compatibility.toml", "rb"))["supplier"]["purrdf"]["repository"])')
# The repository's lint and check-shipped targets enforce production Clippy.
CENSUS_PINNED_CHECK = repository="$(CENSUS_REPOSITORY)" && $(CENSUS) check $(CENSUS_PIN) --reference-repo "$$repository" --no-production-lints --require-module-paths-in-package

# A private root: the install never writes the shared Cargo bin directory, which other tools use at
# a different version. Put $(CENSUS_ROOT)/bin first on PATH for the gate.
CENSUS_ROOT ?= $(HOME)/.cache/sparrow-census-$(CENSUS_VERSION)
# Every recipe finds the pinned tool in the private root, with or without a caller's PATH.
export PATH := $(CENSUS_ROOT)/bin:$(PATH)

install-census:
	cargo install --locked --version '=$(CENSUS_VERSION)' --root '$(CENSUS_ROOT)' cargo-raf-census

census-tool-check:
	@version="$$(cargo-raf-census --version 2>/dev/null)" && test "$$version" = 'cargo-raf-census $(CENSUS_VERSION)' || { echo "error: cargo-raf-census $(CENSUS_VERSION) is required; run 'make install-census' and put $(CENSUS_ROOT)/bin first on PATH" >&2; exit 1; }

census: tools-check census-tool-check
	$(CENSUS) self-test
	$(CENSUS) baseline --format turtle

census-cross: tools-check census-tool-check
	@$(CENSUS_PINNED_CHECK)

# The pinned check reads the workspace's sources, the helper ledger, the lock and the pin. It runs
# only when one of those differs from CENSUS_BASE; otherwise it is skipped with one printed line.
# A failing git comparison runs the check, so an unknown base never skips it.
CENSUS_BASE ?= main
CENSUS_INPUTS := crates Cargo.toml Cargo.lock Makefile helpers-ledger.ttl registry
census-check: tools-check census-tool-check
	$(CENSUS) self-test
	@if git diff --quiet $(CENSUS_BASE) -- $(CENSUS_INPUTS) 2>/dev/null; then \
		echo "census-check: pinned reference check skipped; no census input differs from $(CENSUS_BASE)"; \
	else $(CENSUS_PINNED_CHECK); fi

# Git 2.54's additive hooks preserve existing Stage and repository hooks.
install-hooks:
	git config --local hook.sparrow-verify.event pre-commit
	git config --local hook.sparrow-verify.command 'make precommit'
	git config --local hook.sparrow-verify.parallel false
	git config --local hook.sparrow-verify.enabled true

# Installs the file and journal shipper from the ./bin candidate for HEAD; refuses a dirty tree,
# a missing candidate and a configuration the candidate's --check rejects (deploy/install-ship-files.sh).
install-ship-files:
	deploy/install-ship-files.sh
