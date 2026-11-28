package persistence

import _ "embed" // enables //go:embed directives for SQL migration files

// Migration is a single numbered schema migration applied sequentially
// by [Store.Migrate]. SQL may contain multiple semicolon-separated
// statements.
type Migration struct {
	Version     int
	Description string
	SQL         string
}

//go:embed sql/001_initial.sql
var migration001SQL string

//go:embed sql/002_extended_token_metrics.sql
var migration002SQL string

//go:embed sql/003_workflow_file.sql
var migration003SQL string

//go:embed sql/004_run_history_issue_id_index.sql
var migration004SQL string

//go:embed sql/005_run_history_turns.sql
var migration005SQL string

//go:embed sql/006_display_identifier.sql
var migration006SQL string

//go:embed sql/007_self_review.sql
var migration007SQL string

//go:embed sql/008_reaction_fingerprints.sql
var migration008SQL string

//go:embed sql/009_retry_session_id.sql
var migration009SQL string

//go:embed sql/010_dispatch_rule_routing.sql
var migration010SQL string

//go:embed sql/011_run_history_token_columns.sql
var migration011SQL string

//go:embed sql/012_run_history_tokens_measured.sql
var migration012SQL string

//go:embed sql/013_handoff_absence_resets.sql
var migration013SQL string

//go:embed sql/014_parked_issues.sql
var migration014SQL string

//go:embed sql/015_budget_hold_notices.sql
var migration015SQL string

//go:embed sql/016_session_metadata_requests_measured.sql
var migration016SQL string

//go:embed sql/017_session_metadata_dispatch_id.sql
var migration017SQL string

//go:embed sql/018_aggregate_metrics_unmeasured_sessions.sql
var migration018SQL string

//go:embed sql/019_run_history_unaccounted_turns.sql
var migration019SQL string

//go:embed sql/020_cache_write_tokens.sql
var migration020SQL string

//go:embed sql/021_run_history_configured_settings.sql
var migration021SQL string

//go:embed sql/022_reaction_handoffs.sql
var migration022SQL string

//go:embed sql/023_stage_hops.sql
var migration023SQL string

//go:embed sql/024_stage_chains.sql
var migration024SQL string

//go:embed sql/025_issue_identity.sql
var migration025SQL string

//go:embed sql/026_retry_trigger_parked_identity.sql
var migration026SQL string

//go:embed sql/027_dispatch_context.sql
var migration027SQL string

//go:embed sql/028_run_origin.sql
var migration028SQL string

//go:embed sql/029_session_metadata_unaccounted_turns.sql
var migration029SQL string

//go:embed sql/030_issue_outcomes.sql
var migration030SQL string

//go:embed sql/031_park_and_hop_context.sql
var migration031SQL string

//go:embed sql/032_first_after_hop.sql
var migration032SQL string

//go:embed sql/033_reaction_escalations.sql
var migration033SQL string

//go:embed sql/034_attention_acknowledgements.sql
var migration034SQL string

//go:embed sql/035_run_history_display_identifier_index.sql
var migration035SQL string

//go:embed sql/036_run_events.sql
var migration036SQL string

//go:embed sql/037_stage_funnels.sql
var migration037SQL string

//go:embed sql/038_reaction_activity.sql
var migration038SQL string

//go:embed sql/039_run_history_resume_usage.sql
var migration039SQL string

//go:embed sql/040_run_model_usage.sql
var migration040SQL string

//go:embed sql/041_run_cost.sql
var migration041SQL string

//go:embed sql/042_run_history_completed_at_index.sql
var migration042SQL string

//go:embed sql/043_run_model_unrated_classes.sql
var migration043SQL string

//go:embed sql/044_reaction_triage_outcomes.sql
var migration044SQL string

//go:embed sql/045_run_declared_outcome.sql
var migration045SQL string

//go:embed sql/046_run_history_skills.sql
var migration046SQL string

//go:embed sql/047_parked_issue_release_hand_over.sql
var migration047SQL string

//go:embed sql/048_usage_limit_holds.sql
var migration048SQL string

// reactionActivityMigration is the version of the migration that creates the
// reaction_activity table.
const reactionActivityMigration = 38

//go:embed sql/1001_run_history_held_ms.sql
var migration1001SQL string

//go:embed sql/1002_run_history_environment_image.sql
var migration1002SQL string

//go:embed sql/1003_run_history_exported_commit.sql
var migration1003SQL string

//go:embed sql/1004_plan_satisfaction.sql
var migration1004SQL string

//go:embed sql/1005_run_history_error_detail.sql
var migration1005SQL string

//go:embed sql/1006_run_history_failure_signature.sql
var migration1006SQL string

//go:embed sql/1007_session_grants.sql
var migration1007SQL string

//go:embed sql/1008_supervisor_actions.sql
var migration1008SQL string

//go:embed sql/1009_platform_faults.sql
var migration1009SQL string

//go:embed sql/1010_standing_holds.sql
var migration1010SQL string

//go:embed sql/1011_remote_runs.sql
var migration1011SQL string

//go:embed sql/1012_supervisor_sessions.sql
var migration1012SQL string

//go:embed sql/1013_run_history_worker.sql
var migration1013SQL string

//go:embed sql/1014_criteria_verdicts.sql
var migration1014SQL string

//go:embed sql/1015_handoff_parts.sql
var migration1015SQL string

//go:embed sql/1016_park_record_release.sql
var migration1016SQL string

//go:embed sql/1017_supervisor_dedup.sql
var migration1017SQL string

//go:embed sql/1018_supervisor_session_digest.sql
var migration1018SQL string

//go:embed sql/1019_supervisor_action_profile.sql
var migration1019SQL string

//go:embed sql/1020_merge_and_prove.sql
var migration1020SQL string

//go:embed sql/1021_question_hold_state.sql
var migration1021SQL string

//go:embed sql/1022_forge_token_sets.sql
var migration1022SQL string

//go:embed sql/1023_mirror_comments.sql
var migration1023SQL string

// migrations lists upstream's migrations, numbered from 1 in upstream's
// sequence, then the fork's, numbered from 1001. Upstream merges add lower
// numbers, so a database that already ran fork migrations applies new
// upstream migrations after them. Fork migrations must therefore only add fork-owned tables and
// columns, and never depend on, or change, anything an upstream migration
// may add later. A new fork migration takes the next free version, and its
// SQL file is named for it: TestMigrations_NumberingIsUniqueContiguousAndMatchesFiles
// fails on a reused, skipped or misnamed version.
var migrations = []Migration{
	{Version: 1, Description: "core persistence tables", SQL: migration001SQL},
	{Version: 2, Description: "extended token metrics", SQL: migration002SQL},
	{Version: 3, Description: "workflow file in run history", SQL: migration003SQL},
	{Version: 4, Description: "run_history issue_id index", SQL: migration004SQL},
	{Version: 5, Description: "turns completed in run history", SQL: migration005SQL},
	{Version: 6, Description: "display identifier in run history", SQL: migration006SQL},
	{Version: 7, Description: "self-review metadata in run history", SQL: migration007SQL},
	{Version: 8, Description: "reaction fingerprints for cross-restart dedup", SQL: migration008SQL},
	{Version: 9, Description: "session ID in retry entries for cross-retry resume", SQL: migration009SQL},
	{Version: 10, Description: "dispatch rule routing columns on retry_entries and run_history", SQL: migration010SQL},
	{Version: 11, Description: "run_history token columns", SQL: migration011SQL},
	{Version: 12, Description: "tokens_measured column on run_history", SQL: migration012SQL},
	{Version: 13, Description: "handoff absence sequence reset points", SQL: migration013SQL},
	{Version: 14, Description: "parked issues held out of primary dispatch", SQL: migration014SQL},
	{Version: 15, Description: "budget hold notices for cross-restart tracker-comment dedup", SQL: migration015SQL},
	{Version: 16, Description: "api_requests_measured column on session_metadata", SQL: migration016SQL},
	{Version: 17, Description: "dispatch_id column on session_metadata", SQL: migration017SQL},
	{Version: 18, Description: "unmeasured_sessions column on aggregate_metrics", SQL: migration018SQL},
	{Version: 19, Description: "unaccounted_turns column on run_history", SQL: migration019SQL},
	{Version: 20, Description: "cache_write_tokens column on run_history, session_metadata, and aggregate_metrics", SQL: migration020SQL},
	{Version: 21, Description: "configured model, configured effort, and reported model on run_history", SQL: migration021SQL},
	{Version: 22, Description: "review comments each issue's runs were given", SQL: migration022SQL},
	{Version: 23, Description: "stage hop counts and the previous stage on retry entries and run history", SQL: migration023SQL},
	{Version: 24, Description: "stage chain identifier and hop result on run history, retry entries, and stage hops", SQL: migration024SQL},
	{Version: 25, Description: "issue identity on retry entries and run history", SQL: migration025SQL},
	{Version: 26, Description: "retry trigger and parked issue identity", SQL: migration026SQL},
	{Version: 27, Description: "dispatch context on retry entries, run history, and stage hops", SQL: migration027SQL},
	{Version: 28, Description: "run origin on run history and retry entries", SQL: migration028SQL},
	{Version: 29, Description: "unaccounted_turns column on session_metadata", SQL: migration029SQL},
	{Version: 30, Description: "issue outcomes", SQL: migration030SQL},
	{Version: 31, Description: "run context and issue facts on parked issues and issue facts on stage hops", SQL: migration031SQL},
	{Version: 32, Description: "first run after a stage hop on run history", SQL: migration032SQL},
	{Version: 33, Description: "reaction escalation records", SQL: migration033SQL},
	{Version: 34, Description: "attention acknowledgements", SQL: migration034SQL},
	{Version: 35, Description: "display_identifier index on run_history", SQL: migration035SQL},
	{Version: 36, Description: "dispatch ID on run history and retained run events", SQL: migration036SQL},
	{Version: 37, Description: "blocked runs on run history and live passes", SQL: migration037SQL},
	{Version: reactionActivityMigration, Description: "reaction activity records per stage pass", SQL: migration038SQL},
	{Version: 39, Description: "resume usage on run history", SQL: migration039SQL},
	{Version: 40, Description: "per-model token usage of a run", SQL: migration040SQL},
	{Version: 41, Description: "recorded run cost and live session estimate", SQL: migration041SQL},
	{Version: 42, Description: "completed_at index on run_history", SQL: migration042SQL},
	{Version: 43, Description: "unrated token classes of a run's per-model cost", SQL: migration043SQL},
	{Version: 44, Description: "reaction triage answers per comment set", SQL: migration044SQL},
	{Version: 45, Description: "declared outcome and statement of a run", SQL: migration045SQL},
	{Version: 46, Description: "skill calls of a run on run history", SQL: migration046SQL},
	{Version: 47, Description: "release hand-over columns on parked issues", SQL: migration047SQL},
	{Version: 48, Description: "usage-limit holds and the usage-limit notice flag on retry entries", SQL: migration048SQL},
	{Version: 1001, Description: "held_ms column on run_history", SQL: migration1001SQL},
	{Version: 1002, Description: "environment_image_sha256 column on run_history", SQL: migration1002SQL},
	{Version: 1003, Description: "exported_commit column on run_history", SQL: migration1003SQL},
	{Version: 1004, Description: "plan_satisfaction: what satisfies a plan blocker", SQL: migration1004SQL},
	{Version: 1005, Description: "error_detail column on run_history", SQL: migration1005SQL},
	{Version: 1006, Description: "failure_signature column on run_history", SQL: migration1006SQL},
	{Version: 1007, Description: "session_grants: sessions an operator granted an issue", SQL: migration1007SQL},
	{Version: 1008, Description: "supervisor_actions: what the supervisor token did or tried", SQL: migration1008SQL},
	{Version: 1009, Description: "platform faults and the stories they hold", SQL: migration1009SQL},
	{Version: 1010, Description: "standing_holds: leases on issues that are not running", SQL: migration1010SQL},
	{Version: 1011, Description: "remote_runs: the runs workers hold, re-adopted at start", SQL: migration1011SQL},
	{Version: 1012, Description: "supervisor_sessions: the supervisor's sessions and their spend", SQL: migration1012SQL},
	{Version: 1013, Description: "worker column on run_history", SQL: migration1013SQL},
	{Version: 1014, Description: "criteria_verdicts: the latest review verdict of each story", SQL: migration1014SQL},
	{Version: 1015, Description: "handoff_parts: the parts of a story a session could not do", SQL: migration1015SQL},
	{Version: 1016, Description: "park_record_releases: a park a pull request record released", SQL: migration1016SQL},
	{Version: 1017, Description: "supervisor question kinds and withdrawal, and supervisor_issues", SQL: migration1017SQL},
	{Version: 1018, Description: "digest and actions columns on supervisor_sessions", SQL: migration1018SQL},
	{Version: 1019, Description: "profile column on supervisor_actions", SQL: migration1019SQL},
	{Version: 1020, Description: "merge_and_prove: stories merged, proven after deploy, or reverted", SQL: migration1020SQL},
	{Version: 1021, Description: "state column on platform_fault_holds", SQL: migration1021SQL},
	{Version: 1022, Description: "forge_token_sets: the GitHub tokens of each attempt and sandbox, revoked at their end", SQL: migration1022SQL},
	{Version: 1023, Description: "mirror_comments and mirror_baselines: the comments a tracker mirror is owed", SQL: migration1023SQL},
}
