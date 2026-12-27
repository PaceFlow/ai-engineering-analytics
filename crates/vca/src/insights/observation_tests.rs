use super::{daily, setup, trends, work};
use crate::db::{
    init_app_schema,
    session_store::{
        AgentKind, MessageRecord, SessionRecord, TokenSource, UsageRecord, refresh_session_roots,
        store_session_record,
    },
};
use anyhow::Result;
use chrono::{TimeZone, Utc};
use rusqlite::{Connection, params};
fn db() -> Result<Connection> {
    let c = Connection::open_in_memory()?;
    init_app_schema(&c)?;
    c.execute(
        "INSERT INTO analytics_setting VALUES('observed_provider:codex','2026-10-27T12:00:00Z')",
        [],
    )?;
    c.execute(
        "INSERT INTO metadata_repositories(id,repo_root,repo_name) VALUES(1,'/project','project')",
        [],
    )?;
    Ok(c)
}
fn session(c: &Connection, id: &str, start: &str, end: &str, tokens: i64) -> Result<()> {
    let mut record = SessionRecord::new("codex", id);
    record.started_at = Some(start.into());
    record.ended_at = Some(end.into());
    record.git_branch = Some("topic".into());
    record.messages = vec![
        MessageRecord {
            key: format!("{id}-request"),
            ts: Some(start.into()),
            role: "user".into(),
            text: format!("Implement {id}"),
            is_compaction_summary: false,
        },
        MessageRecord {
            key: format!("{id}-answer"),
            ts: Some(end.into()),
            role: "assistant".into(),
            text: "The requested behavior is implemented".into(),
            is_compaction_summary: false,
        },
    ];
    let mut usage = UsageRecord::new(format!("{id}-usage"));
    usage.ts = Some(end.into());
    usage.model = Some("gpt-5".into());
    usage.input_tokens = tokens;
    record.usage = vec![usage];
    store_session_record(c, &record)?;
    c.execute(
        "UPDATE metadata_sessions SET repository_id=1 WHERE session_id=?1",
        [id],
    )?;
    Ok(())
}
fn refresh(c: &Connection) -> Result<()> {
    refresh_session_roots(c)?;
    super::refresh(c)
}
fn finish(c: &Connection, id: &str, intent: &str) -> Result<()> {
    c.execute("INSERT OR REPLACE INTO classification_override(unit_kind,unit_key,question_id,label) VALUES('task',?1,'intent',?2)",params![format!("codex|{id}|0"),intent])?;
    c.execute("INSERT OR REPLACE INTO classification_override(unit_kind,unit_key,question_id,label) VALUES('task',?1,'outcome','completed_verified')",[format!("codex|{id}|0")])?;
    c.execute(
        "INSERT OR REPLACE INTO task_completion_mark VALUES('codex',?1,0,0,'override',1.0)",
        [id],
    )?;
    refresh(c)
}
fn at() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 10, 27, 12, 0, 0).unwrap()
}
fn opts(from: &str, to: &str) -> trends::Options {
    trends::Options {
        from: Some(from.into()),
        to: Some(to.into()),
        timezone: Some("UTC".into()),
        daily: true,
        ..Default::default()
    }
}
#[test]
fn continued_work_unions_overlaps_and_counts_subagent_usage_once() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "first",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:20:00Z",
        100,
    )?;
    session(
        &c,
        "second",
        "2026-10-01T10:10:00Z",
        "2026-10-01T10:30:00Z",
        200,
    )?;
    session(
        &c,
        "third",
        "2026-10-01T10:25:00Z",
        "2026-10-01T10:40:00Z",
        300,
    )?;
    let mut child = SessionRecord::new("codex", "child");
    child.parent_session_id = Some("first".into());
    child.agent_kind = AgentKind::Subagent;
    child.messages = vec![MessageRecord {
        key: "child-request".into(),
        ts: Some("2026-10-01T10:01:00Z".into()),
        role: "user".into(),
        text: "Investigate".into(),
        is_compaction_summary: false,
    }];
    let mut u = UsageRecord::new("child-u");
    u.ts = Some("2026-10-01T10:02:00Z".into());
    u.input_tokens = 50;
    child.usage.push(u);
    store_session_record(&c, &child)?;
    refresh(&c)?;
    let a = work::resolve_member(&c, "codex:first#0")?;
    let b = work::resolve_member(&c, "codex:second#0")?;
    let d = work::resolve_member(&c, "codex:third#0")?;
    work::insert_relation(
        &c,
        &a,
        &b,
        "continuation",
        "accepted",
        "manual",
        "same goal",
        Some(1.0),
    )?;
    work::insert_relation(
        &c,
        &b,
        &d,
        "continuation",
        "accepted",
        "manual",
        "same goal",
        Some(1.0),
    )?;
    finish(&c, "third", "feature")?;
    let rows = work::items(&c)?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].conversations, 3);
    assert_eq!(rows[0].native_tokens(), Some(650));
    assert_eq!(rows[0].cycle_minutes(), Some(40.0));
    assert_eq!(rows[0].active_minutes(), 40.0);
    refresh(&c)?;
    assert_eq!(work::items(&c)?[0].id, rows[0].id);
    Ok(())
}
#[test]
fn task_usage_and_activity_are_split_at_midnight_and_week_boundary() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "week",
        "2026-10-04T23:50:00Z",
        "2026-10-05T00:10:00Z",
        100,
    )?;
    refresh(&c)?;
    finish(&c, "week", "feature")?;
    let r = trends::report_at(&c, &opts("2026-10-04", "2026-10-05"), at())?;
    assert_eq!(r.periods[0].native_tokens.total, 0);
    assert_eq!(r.periods[1].native_tokens.total, 100);
    assert_eq!(r.periods[0].work_activity_minutes, 10.0);
    assert_eq!(r.periods[1].work_activity_minutes, 10.0);
    assert_eq!(r.periods[0].started, 1);
    assert_eq!(r.periods[1].completed, 1);
    Ok(())
}
#[test]
fn berlin_dst_days_have_real_calendar_boundaries() -> Result<()> {
    let tz: chrono_tz::Tz = "Europe/Berlin".parse()?;
    let d = chrono::NaiveDate::from_ymd_opt(2026, 10, 25).unwrap();
    assert_eq!(
        trends::midnight(tz, d + chrono::Duration::days(1))? - trends::midnight(tz, d)?,
        25 * 3_600_000
    );
    let d = chrono::NaiveDate::from_ymd_opt(2026, 3, 29).unwrap();
    assert_eq!(
        trends::midnight(tz, d + chrono::Duration::days(1))? - trends::midnight(tz, d)?,
        23 * 3_600_000
    );
    Ok(())
}
#[test]
fn lower_bug_share_exposes_unchanged_absolute_bug_work() -> Result<()> {
    let c = db()?;
    for (id, date, tokens, intent) in [
        ("bug-before", "2026-10-01", 100, "bug_fix"),
        ("feature-before", "2026-10-01", 100, "feature"),
        ("bug-after", "2026-10-08", 100, "bug_fix"),
        ("feature-after", "2026-10-08", 900, "feature"),
    ] {
        session(
            &c,
            id,
            &format!("{date}T10:00:00Z"),
            &format!("{date}T10:10:00Z"),
            tokens,
        )?;
        refresh(&c)?;
        finish(&c, id, intent)?;
    }
    let mut o = opts("2026-10-08", "2026-10-08");
    o.baseline_from = Some("2026-10-01".into());
    o.baseline_to = Some("2026-10-01".into());
    let r = trends::report_at(&c, &o, at())?;
    let comparison = r.comparison.unwrap();
    // goal_mix is keyed by work_kind, not intent: these fixture titles
    // ("bug-before" etc.) contain "bug", so the heuristic's own work_kind
    // computation independently lands on "defect" for them.
    let before = comparison
        .before
        .goal_mix
        .iter()
        .find(|m| m.label == "defect")
        .unwrap();
    let after = comparison
        .after
        .goal_mix
        .iter()
        .find(|m| m.label == "defect")
        .unwrap();
    assert_eq!(before.native_tokens, after.native_tokens);
    assert_eq!(before.token_share, Some(0.5));
    assert_eq!(after.token_share, Some(0.1));
    assert_eq!(before.work_items, after.work_items);
    Ok(())
}
#[test]
fn compare_bug_fix_token_share_delta_reads_the_defect_bucket() -> Result<()> {
    let c = db()?;
    for (id, date, tokens, intent) in [
        ("bug-before", "2026-10-01", 100, "bug_fix"),
        ("feature-before", "2026-10-01", 100, "feature"),
        ("bug-after", "2026-10-08", 100, "bug_fix"),
        ("feature-after", "2026-10-08", 900, "feature"),
    ] {
        session(
            &c,
            id,
            &format!("{date}T10:00:00Z"),
            &format!("{date}T10:10:00Z"),
            tokens,
        )?;
        refresh(&c)?;
        finish(&c, id, intent)?;
    }
    let mut o = opts("2026-10-08", "2026-10-08");
    o.baseline_from = Some("2026-10-01".into());
    o.baseline_to = Some("2026-10-01".into());
    let r = trends::report_at(&c, &o, at())?;
    let comparison = r.comparison.unwrap();
    // goal_mix is keyed by work_kind, so the delta must come from "defect",
    // not the intent label "bug_fix" (which never appears in goal_mix).
    let d = comparison
        .deltas
        .iter()
        .find(|d| d.metric == "bug_fix_token_share")
        .unwrap();
    assert_eq!(d.before, Some(0.5));
    assert_eq!(d.after, Some(0.1));
    assert!((d.absolute.unwrap() + 40.0).abs() < 1e-9);
    Ok(())
}
#[test]
fn daily_goal_mix_puts_usage_in_work_kind_buckets_not_intent() -> Result<()> {
    let c = db()?;
    for (id, tokens, intent) in [("bug-day", 100, "bug_fix"), ("feature-day", 300, "feature")] {
        session(
            &c,
            id,
            "2026-10-08T10:00:00Z",
            "2026-10-08T10:10:00Z",
            tokens,
        )?;
        refresh(&c)?;
        finish(&c, id, intent)?;
    }
    let o = daily::Options {
        scope: trends::Scope::default(),
        from: Some("2026-10-08".into()),
        to: Some("2026-10-08".into()),
        timezone: Some("UTC".into()),
        follow_up_days: 14,
    };
    let r = daily::report_at(&c, &o, at())?;
    let day = r.days.iter().find(|d| !d.goal_mix.is_empty()).unwrap();
    let kinds = ["feature", "defect", "chore", "rework", "unclear"];
    for m in &day.goal_mix {
        assert!(
            kinds.contains(&m.label.as_str()),
            "intent label {} leaked into goal_mix",
            m.label
        );
    }
    let tokens: i64 = day.goal_mix.iter().map(|m| m.native_tokens).sum();
    assert!(tokens > 0, "usage must be attributed to work_kind buckets");
    Ok(())
}
#[test]
fn debugging_inside_feature_and_unknown_labels_remain_visible() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "feature",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    refresh(&c)?;
    finish(&c, "feature", "feature")?;
    crate::classify::overrides::set_label(
        &c,
        "turn",
        "codex|feature|0",
        "turn_stage",
        Some("debug_fix"),
        None,
    )?;
    let r = trends::report_at(&c, &opts("2026-10-01", "2026-10-01"), at())?;
    let p = &r.periods[0];
    assert_eq!(p.goal_mix[0].label, "feature");
    let stage = p
        .activity_mix
        .iter()
        .find(|m| m.label == "debug_fix")
        .unwrap();
    assert_eq!(stage.native_tokens, 100);
    assert_eq!(stage.activity_minutes, 10.0);
    Ok(())
}
#[test]
fn missing_and_estimated_usage_do_not_become_native_zero() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "missing",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        0,
    )?;
    session(
        &c,
        "estimate",
        "2026-10-01T11:00:00Z",
        "2026-10-01T11:10:00Z",
        250,
    )?;
    c.execute(
        "UPDATE fact_session_usage SET token_source=?1 WHERE session_id='estimate'",
        [TokenSource::EstimatedText.as_str()],
    )?;
    refresh(&c)?;
    finish(&c, "missing", "feature")?;
    finish(&c, "estimate", "feature")?;
    let r = trends::report_at(&c, &opts("2026-10-01", "2026-10-01"), at())?;
    let p = &r.periods[0];
    assert_eq!(p.tokens_per_completed.samples, 0);
    assert_eq!(p.tokens_per_completed.missing, 2);
    assert_eq!(p.estimated_tokens.total, 250);
    assert_eq!(p.coverage.missing_usage, 1);
    let mut o = opts("2026-10-01", "2026-10-01");
    o.scope.include_estimated = true;
    let r = trends::report_at(&c, &o, at())?;
    assert_eq!(r.periods[0].tokens_per_completed.median, Some(250.0));
    Ok(())
}
#[test]
fn total_tokens_and_cost_sum_across_mixed_native_usage() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "native_part",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    session(
        &c,
        "estimated_part",
        "2026-10-01T10:20:00Z",
        "2026-10-01T10:30:00Z",
        250,
    )?;
    c.execute(
        "UPDATE fact_session_usage SET token_source=?1 WHERE session_id='estimated_part'",
        [TokenSource::EstimatedText.as_str()],
    )?;
    refresh(&c)?;
    let a = work::resolve_member(&c, "codex:native_part#0")?;
    let b = work::resolve_member(&c, "codex:estimated_part#0")?;
    work::insert_relation(
        &c,
        &a,
        &b,
        "continuation",
        "accepted",
        "manual",
        "same goal",
        Some(1.0),
    )?;
    refresh(&c)?;
    let rows = work::items(&c)?;
    assert_eq!(rows.len(), 1);
    // native_tokens() is strict (every usage event must be native); this
    // goal has one estimated event, so it reports unknown rather than a
    // partial number.
    assert_eq!(rows[0].native_tokens(), None);
    // total_tokens() sums regardless of native/estimated status.
    assert_eq!(rows[0].total_tokens(), 350);
    assert!(rows[0].api_equivalent_cost_total().is_some());
    Ok(())
}
#[test]
fn premature_completion_is_reopened_and_correction_goal_stays_separate() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "first",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    refresh(&c)?;
    finish(&c, "first", "feature")?;
    session(
        &c,
        "reopened",
        "2026-10-02T10:00:00Z",
        "2026-10-02T10:20:00Z",
        200,
    )?;
    session(
        &c,
        "fix",
        "2026-10-03T10:00:00Z",
        "2026-10-03T10:10:00Z",
        50,
    )?;
    refresh(&c)?;
    let a = work::resolve_member(&c, "codex:first#0")?;
    let b = work::resolve_member(&c, "codex:reopened#0")?;
    let d = work::resolve_member(&c, "codex:fix#0")?;
    work::insert_relation(
        &c,
        &a,
        &b,
        "reopens",
        "accepted",
        "manual",
        "still broken",
        Some(1.0),
    )?;
    work::insert_relation(
        &c,
        &a,
        &d,
        "corrects_previous_work",
        "accepted",
        "manual",
        "separate correction",
        Some(1.0),
    )?;
    let rows = work::items(&c)?;
    assert_eq!(rows.len(), 2);
    let w = rows.iter().find(|w| w.members.len() == 2).unwrap();
    assert_eq!(w.state, "open");
    assert!(w.initial_completed_at.is_some());
    assert!(w.completed_at.is_none());
    finish(&c, "reopened", "feature")?;
    let r = trends::report_at(&c, &opts("2026-10-01", "2026-10-01"), at())?;
    assert_eq!(r.periods[0].reopen_rate, Some(1.0));
    assert_eq!(r.periods[0].correction_rate, Some(1.0));
    Ok(())
}
#[test]
fn raw_validation_does_not_close_work_without_goal_evidence() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "check",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    refresh(&c)?;
    c.execute("UPDATE derived_task SET completed_at='2026-10-01T10:10:00Z',completion_source='validation_pass'",[])?;
    assert_eq!(work::items(&c)?[0].state, "open");
    Ok(())
}
#[test]
fn milestone_excludes_spanning_lifecycle_but_keeps_spend() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "span",
        "2026-10-01T10:00:00Z",
        "2026-10-10T10:10:00Z",
        100,
    )?;
    refresh(&c)?;
    finish(&c, "span", "feature")?;
    let id = setup::save_milestone(
        &c,
        None,
        "Installed skill",
        "2026-10-05T12:00:00Z",
        Some("/project"),
        "skill",
        "",
        None,
    )?;
    let o = trends::Options {
        around: Some(id.to_string()),
        timezone: Some("UTC".into()),
        ..Default::default()
    };
    let r = trends::report_at(&c, &o, at())?;
    let after = r.comparison.unwrap().after;
    assert_eq!(after.native_tokens.total, 100);
    assert_eq!(after.cycle_minutes.excluded, 1);
    assert_eq!(after.spanning_change_ids.len(), 1);
    assert!(after.provisional);
    Ok(())
}
fn file_mtime_rfc3339(path: &std::path::Path) -> Result<String> {
    let modified = std::fs::metadata(path)?.modified()?;
    Ok(chrono::DateTime::<chrono::Utc>::from(modified).to_rfc3339())
}
#[test]
fn setup_scans_date_by_file_mtime_but_never_invent_historical_version() -> Result<()> {
    let c = db()?;
    let dir = tempfile::tempdir()?;
    let skill = dir.path().join("review");
    std::fs::create_dir(&skill)?;
    let skill_md = skill.join("SKILL.md");
    std::fs::write(&skill_md, "Review carefully")?;
    let created_at = file_mtime_rfc3339(&skill_md)?;
    setup::capture(&c, Some("/nonexistent"), &[dir.path().to_path_buf()])?;
    let first = setup::observations(&c, Some("/nonexistent"))?;
    let row = first
        .iter()
        .find(|o| o.identity.ends_with("review/SKILL.md"))
        .unwrap();
    assert_eq!(row.effective_at.as_deref(), Some(created_at.as_str()));
    assert_eq!(row.state, "first_observed");
    assert!(row.fingerprint.is_some());
    std::fs::write(&skill_md, "Review changes carefully")?;
    let changed_at = file_mtime_rfc3339(&skill_md)?;
    setup::capture(&c, Some("/nonexistent"), &[dir.path().to_path_buf()])?;
    std::fs::remove_file(&skill_md)?;
    setup::capture(&c, Some("/nonexistent"), &[dir.path().to_path_buf()])?;
    let rows: Vec<_> = setup::observations(&c, Some("/nonexistent"))?
        .into_iter()
        .filter(|o| o.identity.ends_with("review/SKILL.md"))
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[1].state, "changed");
    assert_eq!(rows[1].effective_at.as_deref(), Some(changed_at.as_str()));
    assert_eq!(rows[2].state, "removed");
    assert!(rows[2].previous_observed_at.is_some());
    // A deleted file has no mtime to read, so removal is left undated rather
    // than invented.
    assert!(rows[2].effective_at.is_none());
    Ok(())
}
#[test]
fn auto_classification_inherits_global_enable_and_keeps_project_limits() -> Result<()> {
    let c = db()?;
    // `classify::automatic::status` compares against the real `Utc::now()`
    // (it has no injectable test clock), so this session's start must stay
    // within `ClassifierConfig::default().backfill_days` of whenever this
    // test actually runs, not a date that was "recent" when it was written.
    let recent_start = chrono::Utc::now() - chrono::Duration::days(1);
    let recent_end = recent_start + chrono::Duration::minutes(10);
    session(
        &c,
        "old",
        &recent_start.to_rfc3339(),
        &recent_end.to_rfc3339(),
        100,
    )?;
    refresh(&c)?;
    let mut config = crate::classify::config::ClassifierConfig::default();
    let before = crate::classify::automatic::status(&c, None, &config)?;
    assert_eq!(before.len(), 1);
    assert!(!before[0].enabled);
    assert_eq!(before[0].pending, 1);
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM classifier_auto_project", [], |r| r
            .get::<_, i64>(0))?,
        0
    );
    crate::classify::automatic::configure_limits(&c, "/project", 2.0, 0.5, 10000)?;
    assert!(!crate::classify::automatic::status(&c, None, &config)?[0].enabled);
    config.enabled = true;
    let status = crate::classify::automatic::status(&c, Some("/project"), &config)?;
    assert_eq!(status.len(), 1);
    assert_eq!(status[0].pending, 1);
    assert_eq!(status[0].spent_usd, 0.0);
    assert!(status[0].enabled);
    config.enabled = false;
    assert!(!crate::classify::automatic::status(&c, None, &config)?[0].enabled);
    Ok(())
}
#[test]
fn report_drilldowns_reconcile_with_tui_query() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "one",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    refresh(&c)?;
    finish(&c, "one", "feature")?;
    let filter = crate::explore::Filters {
        from: Some("2026-10-01".into()),
        to: Some("2026-10-01".into()),
        repo: Some("/project".into()),
        ..Default::default()
    };
    c.execute("INSERT INTO analytics_setting VALUES('timezone','UTC')", [])?;
    let data = crate::tui::data::fetch(&c, &crate::tui::data::Query::Trends(filter, None))?;
    let crate::tui::data::Data::Trends(report) = data else {
        panic!("wrong response")
    };
    assert_eq!(report.periods[0].native_tokens.total, 100);
    let ids = crate::tui::trend_ui::contributors(&report, 0, 0);
    assert_eq!(ids, report.periods[0].contributing_work_ids);
    assert_eq!(ids.len(), 1);
    Ok(())
}

#[test]
fn corpus_persistent_inputs_roundtrip_without_classification_opt_in() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "saved",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    refresh(&c)?;
    finish(&c, "saved", "research")?;
    c.execute(
        "INSERT INTO analytics_setting VALUES('timezone','Europe/Berlin')",
        [],
    )?;
    crate::classify::automatic::configure_limits(&c, "/project", 2.0, 0.5, 56)?;
    let temp = tempfile::tempdir()?;
    let file = temp.path().join("inputs.json");
    crate::corpus::observations::save(&c, &file, "codex", "saved", Some("/project"))?;
    let restored = db()?;
    session(
        &restored,
        "saved",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    crate::corpus::observations::restore(&restored, &file, &serde_json::Map::new())?;
    refresh(&restored)?;
    assert_eq!(work::items(&c)?, work::items(&restored)?);
    let n: i64 = restored.query_row("SELECT COUNT(*) FROM classifier_auto_project", [], |r| {
        r.get(0)
    })?;
    assert_eq!(n, 0);
    assert_eq!(trends::timezone(&restored, None)?.0.name(), "Europe/Berlin");
    Ok(())
}

#[test]
fn resegmentation_suspends_manual_decisions_instead_of_reusing_task_number() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "edit",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    session(
        &c,
        "other",
        "2026-10-02T10:00:00Z",
        "2026-10-02T10:10:00Z",
        100,
    )?;
    refresh(&c)?;
    finish(&c, "edit", "feature")?;
    let old = work::resolve_member(&c, "codex:edit#0")?;
    let other = work::resolve_member(&c, "codex:other#0")?;
    work::insert_relation(
        &c,
        &old,
        &other,
        "continuation",
        "accepted",
        "manual",
        "same goal",
        Some(1.0),
    )?;
    // A different source request now occupies index zero.
    c.execute("UPDATE fact_session_message SET message_key='replacement' WHERE session_id='edit' AND role='user'",[])?;
    refresh(&c)?;
    let n: i64 = c.query_row(
        "SELECT COUNT(*) FROM classification_override WHERE unit_key='codex|edit|0'",
        [],
        |r| r.get(0),
    )?;
    assert_eq!(n, 0);
    let pending: i64 = c.query_row(
        "SELECT COUNT(*) FROM work_saved_decision WHERE review_reason IS NOT NULL",
        [],
        |r| r.get(0),
    )?;
    assert!(pending >= 2);
    assert_eq!(work::items(&c)?.len(), 2);
    assert!(
        work::relations(&c)?
            .iter()
            .any(|r| r.source == "manual" && r.review_reason.is_some())
    );
    refresh(&c)?;
    assert_eq!(work::items(&c)?.len(), 2);
    Ok(())
}

#[test]
fn native_components_and_reasoning_are_not_counted_twice() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "components",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    c.execute("UPDATE fact_session_usage SET cached_input_tokens=50,cache_creation_tokens=20,output_tokens=30,reasoning_tokens=10,reasoning_in_output=1,total_tokens=200",[])?;
    refresh(&c)?;
    let items = work::items(&c)?;
    let t = &items[0].usage[0].tokens;
    assert_eq!(
        (
            t.uncached_input,
            t.cache_read,
            t.cache_write,
            t.output,
            t.reasoning_extra,
            t.total
        ),
        (100, 50, 20, 30, 0, 200)
    );
    c.execute(
        "UPDATE fact_session_usage SET reasoning_in_output=0,total_tokens=210",
        [],
    )?;
    refresh(&c)?;
    assert_eq!(work::items(&c)?[0].usage[0].tokens.total, 210);
    Ok(())
}

#[test]
fn explicit_continuation_and_manual_rejection_survive_refresh() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "previous-goal",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    session(
        &c,
        "continuation",
        "2026-10-02T10:00:00Z",
        "2026-10-02T10:10:00Z",
        100,
    )?;
    c.execute("UPDATE fact_session_message SET content='Continue previous-goal' WHERE session_id='continuation' AND role='user'",[])?;
    refresh(&c)?;
    assert_eq!(work::items(&c)?.len(), 1);
    let relation = work::relations(&c)?
        .into_iter()
        .find(|r| r.source == "explicit_reference")
        .unwrap();
    work::decide(&c, &relation.id, false)?;
    refresh(&c)?;
    assert_eq!(work::items(&c)?.len(), 2);
    assert!(
        work::relations(&c)?
            .iter()
            .any(|r| r.decision == "rejected" && r.source == "manual")
    );
    Ok(())
}

#[test]
fn automatic_status_reads_real_newline_source_ids_and_defers_active_work() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "old",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    let now = Utc::now().to_rfc3339();
    session(&c, "active", &now, &now, 100)?;
    crate::db::session_store::mark_source_ingested(
        &c,
        "codex",
        "source",
        "fp",
        &["old", "active"],
    )?;
    refresh(&c)?;
    crate::classify::automatic::configure_limits(&c, "/project", 2.0, 0.5, 3650)?;
    let rows = crate::classify::automatic::status(&c, Some("/project"), &Default::default())?;
    assert_eq!(rows[0].pending, 1);
    assert_eq!(rows[0].deferred, 1);
    Ok(())
}

#[test]
fn followup_requires_observed_history_not_just_elapsed_wall_clock() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "done",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    refresh(&c)?;
    finish(&c, "done", "feature")?;
    c.execute(
        "DELETE FROM analytics_setting WHERE key LIKE 'observed_provider:%'",
        [],
    )?;
    let r = trends::report_at(&c, &opts("2026-10-01", "2026-10-01"), at())?;
    assert_eq!(r.periods[0].mature_followups, 0);
    assert_eq!(r.periods[0].pending_followups, 1);
    assert_eq!(r.periods[0].reopen_rate, None);
    Ok(())
}

#[test]
fn empty_startup_conversations_do_not_become_open_engineering_goals() -> Result<()> {
    let c = db()?;
    let mut s = SessionRecord::new("codex", "empty");
    s.started_at = Some("2026-10-01T10:00:00Z".into());
    s.ended_at = Some("2026-10-01T10:00:03Z".into());
    store_session_record(&c, &s)?;
    refresh(&c)?;
    let items = work::items(&c)?;
    assert_eq!(items.len(), 1);
    assert!(!items[0].observed_activity);
    assert_eq!(items[0].state, "unobserved");
    let report = trends::report_at(&c, &opts("2026-10-01", "2026-10-01"), at())?;
    let p = &report.periods[0];
    assert_eq!((p.started, p.open, p.completed), (0, 0, 0));
    assert_eq!(p.coverage.empty_conversations_excluded, 1);
    assert_eq!(
        c.query_row("SELECT COUNT(*) FROM metadata_sessions", [], |r| r
            .get::<_, i64>(0))?,
        1
    );
    Ok(())
}

#[test]
fn incomplete_sources_and_unknown_goal_completion_are_visible_and_scoped() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "work",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    refresh(&c)?;
    c.execute("INSERT INTO analytics_setting VALUES('source_error:opencode','Unsupported future source layout')",[])?;
    let mut o = opts("2026-10-01", "2026-10-01");
    let r = trends::report_at(&c, &o, at())?;
    assert!(r.source_errors.contains_key("opencode"));
    assert!(
        r.warnings
            .iter()
            .any(|w| w.contains("Missing activity must not be interpreted as zero"))
    );
    assert!(
        r.warnings
            .iter()
            .any(|w| w.contains("No supported goal completions"))
    );
    assert_eq!(r.periods[0].cycle_minutes.median, None);
    o.scope.providers = vec!["codex".into()];
    assert!(trends::report_at(&c, &o, at())?.source_errors.is_empty());
    Ok(())
}

#[test]
fn comparisons_warn_when_the_baseline_predates_recorded_history() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "first",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    refresh(&c)?;
    let mut o = opts("2026-10-01", "2026-10-07");
    o.compare = true;
    let r = trends::report_at(&c, &o, at())?;
    let comparison = r.comparison.unwrap();
    assert!(comparison.before.coverage.before_first_observation);
    assert!(!comparison.after.coverage.before_first_observation);
    assert!(r.warnings.iter().any(|s| s.contains("unverified coverage")));
    Ok(())
}

fn multica_run(c: &Connection, id: &str, day: u32, opening: &str) -> Result<()> {
    let start = format!("2026-10-{day:02}T04:00:00Z");
    session(c, id, &start, &format!("2026-10-{day:02}T04:10:00Z"), 100)?;
    c.execute(
        "UPDATE fact_session_message SET content=?1 WHERE session_id=?2 AND role='user'",
        params![opening, id],
    )?;
    Ok(())
}
const PREAMBLE: &str = "You are running as a local coding agent for a Multica workspace.\n";

#[test]
fn runs_for_one_assigned_issue_are_one_goal_across_phases() -> Result<()> {
    let c = db()?;
    let issue = |id: &str, task: &str| {
        format!("{PREAMBLE}Your assigned issue ID is: {id}\n**Task:** {task}")
    };
    multica_run(
        &c,
        "root-cause",
        1,
        &issue("01a1577e-0001", "root-cause the emit recursion"),
    )?;
    multica_run(
        &c,
        "implement",
        2,
        &issue("01a1577e-0001", "implement the bounded fix"),
    )?;
    multica_run(
        &c,
        "validate",
        3,
        &issue("01a1577e-0001", "black-box validation"),
    )?;
    multica_run(&c, "other", 4, &issue("01a1577e-0002", "unrelated issue"))?;
    refresh(&c)?;
    let mut sizes: Vec<usize> = work::items(&c)?.iter().map(|w| w.conversations).collect();
    sizes.sort();
    assert_eq!(sizes, vec![1, 3]);
    assert_eq!(
        work::relations(&c)?
            .iter()
            .filter(|r| r.source == "assigned_issue")
            .count(),
        2
    );
    // A person can still split them, and that survives a refresh.
    let link = work::relations(&c)?
        .into_iter()
        .find(|r| r.source == "assigned_issue")
        .unwrap();
    work::decide(&c, &link.id, false)?;
    refresh(&c)?;
    assert_eq!(work::items(&c)?.len(), 3);
    Ok(())
}

#[test]
fn automatic_links_never_merge_different_issues_or_autopilot_runs() -> Result<()> {
    let c = db()?;
    multica_run(
        &c,
        "day1",
        1,
        &format!("{PREAMBLE}Your assigned issue ID is: 01a0d6b8-0001\nDaily digest"),
    )?;
    multica_run(
        &c,
        "day2",
        2,
        &format!("{PREAMBLE}Your assigned issue ID is: 01a0e62b-0002\nDaily digest"),
    )?;
    let autopilot = |run: &str| {
        format!(
            "{PREAMBLE}This task was triggered by an Autopilot in run-only mode.\nAutopilot run ID: {run}\nAutopilot ID: 87ddf63d-3fb7\nAutopilot title: Delivery reconciler"
        )
    };
    multica_run(&c, "run1", 3, &autopilot("01a15062-0001"))?;
    multica_run(&c, "run2", 4, &autopilot("01a15062-0002"))?;
    refresh(&c)?;
    let link = |a: &str, b: &str, source: &str| -> Result<()> {
        let (a, b) = (
            work::resolve_member(&c, &format!("codex:{a}#0"))?,
            work::resolve_member(&c, &format!("codex:{b}#0"))?,
        );
        work::insert_relation(
            &c,
            &a,
            &b,
            "continuation",
            "accepted",
            source,
            "continues",
            Some(0.9),
        )?;
        Ok(())
    };
    link("day1", "day2", "classifier")?;
    link("run1", "run2", "classifier")?;
    assert_eq!(work::items(&c)?.len(), 4);
    // A manual link is the person's decision and is applied.
    link("day1", "day2", "manual")?;
    assert_eq!(work::items(&c)?.len(), 3);
    Ok(())
}

#[test]
fn config_changes_are_dated_by_the_real_commit_time() -> Result<()> {
    let c = db()?;
    c.execute(
        "INSERT INTO fact_commit (repo_root, commit_sha, commit_time, subject)
         VALUES ('/project', 'c1', '2026-11-20T09:00:00Z', 'add a code-review skill')",
        [],
    )?;
    c.execute(
        "INSERT INTO fact_commit_file_change (repo_root, commit_sha, rel_path, change_type)
         VALUES ('/project', 'c1', '.claude/skills/review/SKILL.md', 'add')",
        [],
    )?;
    c.execute(
        "INSERT INTO fact_commit_file_change (repo_root, commit_sha, rel_path, change_type)
         VALUES ('/project', 'c1', 'src/lib.rs', 'modify')",
        [],
    )?;
    // `capture()` also scans this machine's real home-directory skills
    // unconditionally, so assert on the specific identity rather than the
    // total count (same workaround `setup_scans_never_invent_install_time_or_historical_version` uses).
    setup::capture(&c, None, &[])?;
    let rows = setup::observations(&c, None)?;
    let row = rows
        .iter()
        .find(|o| o.identity == ".claude/skills/review/SKILL.md")
        .expect("git-sourced observation");
    assert_eq!(row.source, "git");
    assert_eq!(row.kind, "skill");
    assert_eq!(row.state, "first_observed");
    assert_eq!(row.effective_at.as_deref(), Some("2026-11-20T09:00:00Z"));
    assert!(row.detail.contains("add a code-review skill"));
    assert!(
        !rows.iter().any(|o| o.identity == "src/lib.rs"),
        "a non-config file change must not produce an observation"
    );
    // `trends --around` takes the git observation directly.
    let o = trends::Options {
        around: Some(row.id.clone()),
        timezone: Some("UTC".into()),
        ..Default::default()
    };
    let report = trends::report_at(&c, &o, at())?;
    let marker = report.comparison.unwrap().milestone.unwrap();
    assert_eq!(marker.kind, "observation:git");
    assert_eq!(marker.observation_id.as_deref(), Some(row.id.as_str()));
    // Re-running is a no-op: no duplicate observation for the same commit+path.
    setup::capture(&c, None, &[])?;
    let rows = setup::observations(&c, None)?;
    assert_eq!(
        rows.iter()
            .filter(|o| o.identity == ".claude/skills/review/SKILL.md")
            .count(),
        1
    );
    Ok(())
}

fn change(conn: &Connection, session: &str, ts: &str, side: &str, hashes: &[&str]) -> Result<()> {
    conn.execute(
        "INSERT INTO fact_session_code_change(provider, session_id, change_ts, repo_root, rel_path, source_kind)
         VALUES ('codex', ?1, ?2, '/project', 'src/a.rs', 'tool_write')",
        params![session, ts],
    )?;
    let id = conn.last_insert_rowid();
    for hash in hashes {
        conn.execute(
            "INSERT INTO fact_session_code_change_line_hashes(code_change_id, side, line_hash, count)
             VALUES (?1, ?2, ?3, 1)",
            params![id, side, hash],
        )?;
    }
    Ok(())
}

#[test]
fn goal_reworking_earlier_ai_lines_is_labeled_rework_over_its_own_work_kind() -> Result<()> {
    let c = db()?;
    // No shared git_branch: `session()` sets the same branch on every call,
    // which would make these two sessions one same_branch_followup root and
    // mask the touches_earlier_ai_lines relation this test is about.
    for (id, start, end) in [
        (
            "earlier_fix",
            "2026-10-01T10:00:00Z",
            "2026-10-01T11:00:00Z",
        ),
        ("later_fix", "2026-10-03T10:00:00Z", "2026-10-03T11:00:00Z"),
    ] {
        let mut record = SessionRecord::new("codex", id);
        record.started_at = Some(start.into());
        record.ended_at = Some(end.into());
        record.messages = vec![
            MessageRecord {
                key: format!("{id}-request"),
                ts: Some(start.into()),
                role: "user".into(),
                text: format!("Implement {id}"),
                is_compaction_summary: false,
            },
            MessageRecord {
                key: format!("{id}-answer"),
                ts: Some(end.into()),
                role: "assistant".into(),
                text: "The requested behavior is implemented".into(),
                is_compaction_summary: false,
            },
        ];
        store_session_record(&c, &record)?;
        c.execute(
            "UPDATE metadata_sessions SET repository_id=1 WHERE session_id=?1",
            [id],
        )?;
    }
    change(
        &c,
        "earlier_fix",
        "2026-10-01T10:05:00Z",
        "+",
        &["h1", "h2", "h3", "h4"],
    )?;
    change(
        &c,
        "later_fix",
        "2026-10-03T10:05:00Z",
        "-",
        &["h1", "h2", "h3", "zz"],
    )?;
    refresh(&c)?;
    let (kind,): (String,) = c.query_row(
        "SELECT relation_kind FROM derived_task_relation
         WHERE from_session = 'earlier_fix' AND to_session = 'later_fix'",
        [],
        |row| Ok((row.get(0)?,)),
    )?;
    assert_eq!(kind, "touches_earlier_ai_lines");

    // Join both tasks into one goal, same as a continuation would.
    let a = work::resolve_member(&c, "codex:earlier_fix#0")?;
    let b = work::resolve_member(&c, "codex:later_fix#0")?;
    work::insert_relation(
        &c,
        &a,
        &b,
        "continuation",
        "accepted",
        "manual",
        "same goal",
        Some(1.0),
    )?;

    // The later task's own work_kind says feature; the relation says it is
    // a defect correction of earlier AI lines. The goal must prefer rework.
    c.execute(
        "INSERT OR REPLACE INTO classification_override(unit_kind,unit_key,question_id,label)
         VALUES('task','codex|later_fix|0','work_kind','feature')",
        [],
    )?;
    let relation_key = crate::insights::relations::relation_unit_key(
        &("codex".into(), "earlier_fix".into(), 0),
        &("codex".into(), "later_fix".into(), 0),
    );
    c.execute(
        "INSERT OR REPLACE INTO classification_override(unit_kind,unit_key,question_id,label)
         VALUES('relation',?1,'rework_kind','defect_correction')",
        [relation_key],
    )?;
    refresh(&c)?;

    let rows = work::items(&c)?;
    let goal = rows
        .iter()
        .find(|w| w.conversations == 2)
        .expect("earlier_fix and later_fix joined into one goal");
    assert_eq!(goal.work_kind, "rework");
    assert_eq!(goal.work_kind_source, "relation");
    Ok(())
}
#[test]
fn summarize_totals_and_work_kind_counts_across_goals() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "feat_one",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:10:00Z",
        100,
    )?;
    session(
        &c,
        "fix_one",
        "2026-10-02T10:00:00Z",
        "2026-10-02T10:20:00Z",
        200,
    )?;
    finish(&c, "feat_one", "feature_request")?;
    finish(&c, "fix_one", "bug_fix")?;
    c.execute(
        "INSERT OR REPLACE INTO classification_override(unit_kind,unit_key,question_id,label)
         VALUES('task','codex|feat_one|0','work_kind','feature')",
        [],
    )?;
    c.execute(
        "INSERT OR REPLACE INTO classification_override(unit_kind,unit_key,question_id,label)
         VALUES('task','codex|fix_one|0','work_kind','defect')",
        [],
    )?;
    refresh(&c)?;

    let rows = work::items(&c)?;
    assert_eq!(rows.len(), 2);
    let summary = work::summarize(&rows);
    assert_eq!(summary.count, 2);
    assert_eq!(summary.total_tokens, 300);
    assert!(summary.total_cost_usd.is_some());
    assert_eq!(summary.verified, 2);
    assert_eq!(summary.by_work_kind.get("feature"), Some(&1));
    assert_eq!(summary.by_work_kind.get("defect"), Some(&1));
    Ok(())
}
#[test]
fn work_item_json_includes_computed_cost_and_time_fields() -> Result<()> {
    let c = db()?;
    session(
        &c,
        "solo",
        "2026-10-01T10:00:00Z",
        "2026-10-01T10:15:00Z",
        150,
    )?;
    finish(&c, "solo", "feature_request")?;

    let rows = work::items(&c)?;
    let w = &rows[0];
    let json = serde_json::to_value(work::WorkItemJson::from(w))?;
    assert_eq!(json["total_tokens"], serde_json::json!(w.total_tokens()));
    assert_eq!(json["cycle_minutes"], serde_json::json!(w.cycle_minutes()));
    assert_eq!(
        json["active_minutes"],
        serde_json::json!(w.active_minutes())
    );
    assert!(json["cost_usd"].is_number());
    // The flattened `WorkItem` fields are still present alongside the computed ones.
    assert_eq!(json["id"], serde_json::json!(w.id));
    assert_eq!(json["work_kind"], serde_json::json!("feature"));
    Ok(())
}

// ── Goal lifecycle ─────────────────────────────────────────────────────────

/// The goal checker's (`jev`) outcome label for a one-task session.
fn checker_outcome(c: &Connection, id: &str, label: &str) -> Result<()> {
    c.execute(
        "INSERT INTO classification_result(unit_kind,unit_key,question_id,question_version,source,label,band,cache_key)
         VALUES('task',?1,'outcome','v','jev',?2,'confident','k')",
        params![format!("codex|{id}|0"), label],
    )?;
    Ok(())
}

fn landed_commit(
    landed: &str,
    reverted: Option<&str>,
    bug_fix: Option<(&str, &str)>,
) -> super::lifecycle::CommitFacts {
    let ts = |s: &str| super::structure::parse_ts(s);
    super::lifecycle::CommitFacts {
        repo_root: "/project".into(),
        committed_at: ts(landed),
        landed_at: ts(landed),
        reverted: reverted.is_some(),
        reverted_at: reverted.and_then(ts),
        first_bug_fix: bug_fix.map(|(sha, at)| (sha.to_string(), ts(at))),
        ai_lines_landed: 10,
        ..Default::default()
    }
}

/// Five goals: done and survived, done then reverted, partial, abandoned, no code.
fn lifecycle_fixture() -> Result<(Connection, Vec<work::WorkItem>)> {
    let c = db()?;
    for (id, day) in [
        ("survives", 1),
        ("reverted", 2),
        ("partial", 3),
        ("abandoned", 4),
        ("nocode", 5),
    ] {
        session(
            &c,
            id,
            &format!("2026-10-0{day}T10:00:00Z"),
            &format!("2026-10-0{day}T10:30:00Z"),
            100,
        )?;
    }
    for (id, label) in [
        ("survives", "completed_verified"),
        ("reverted", "completed_unverified"),
        ("partial", "partial"),
        ("abandoned", "abandoned_redirected"),
        ("nocode", "answered"),
    ] {
        checker_outcome(&c, id, label)?;
    }
    refresh(&c)?;
    let items = work::items(&c)?;
    Ok((c, items))
}

fn goal_for<'a>(items: &'a [work::WorkItem], session: &str) -> &'a work::WorkItem {
    items
        .iter()
        .find(|w| w.members.iter().any(|m| m.task.session_id == session))
        .unwrap()
}

/// Gives the goal holding `session` these commits, as `vca work` would.
fn give_commits(items: &mut [work::WorkItem], session: &str, shas: &[&str]) {
    let w = items
        .iter_mut()
        .find(|w| w.members.iter().any(|m| m.task.session_id == session))
        .unwrap();
    w.code.shas = shas.iter().map(|s| s.to_string()).collect();
}

fn at_ms(s: &str) -> i64 {
    super::structure::parse_ts(s).unwrap()
}

#[test]
fn checker_outcomes_set_goal_state_but_heuristics_do_not() -> Result<()> {
    let (c, items) = lifecycle_fixture()?;
    let state = |s: &str| goal_for(&items, s).state.clone();
    assert_eq!(state("survives"), "completed");
    assert!(goal_for(&items, "survives").verified);
    assert!(goal_for(&items, "survives").completed_at.is_none());
    assert_eq!(state("reverted"), "completed");
    assert_eq!(state("partial"), "partial");
    assert_eq!(state("abandoned"), "abandoned");
    assert_eq!(state("nocode"), "completed");
    // A heuristic outcome alone keeps the goal open.
    session(
        &c,
        "heuristic",
        "2026-10-06T10:00:00Z",
        "2026-10-06T10:30:00Z",
        100,
    )?;
    refresh(&c)?;
    let items = work::items(&c)?;
    let w = goal_for(&items, "heuristic");
    assert_eq!(
        w.members[0].task.outcome_source.as_deref(),
        Some("heuristic")
    );
    assert_eq!(w.state, "open");
    Ok(())
}

#[test]
fn lifecycle_records_judge_survival_per_goal() -> Result<()> {
    use super::lifecycle::{Facts, Options, build, summarize};
    let (_c, mut items) = lifecycle_fixture()?;
    for (session, sha) in [
        ("survives", "a1"),
        ("reverted", "b1"),
        ("partial", "c1"),
        ("abandoned", "d1"),
    ] {
        give_commits(&mut items, session, &[sha]);
    }
    let mut facts = Facts::default();
    facts.commits.insert(
        "a1".into(),
        landed_commit("2026-10-01T11:00:00Z", None, None),
    );
    facts.commits.insert(
        "b1".into(),
        landed_commit("2026-10-02T11:00:00Z", Some("2026-10-05T00:00:00Z"), None),
    );
    facts.commits.insert(
        "c1".into(),
        landed_commit("2026-10-03T11:00:00Z", None, None),
    );
    let mut unlanded = landed_commit("2026-10-04T11:00:00Z", None, None);
    unlanded.landed_at = None;
    facts.commits.insert("d1".into(), unlanded);
    let opts = Options {
        now_ms: at_ms("2026-12-01T00:00:00Z"),
        refresh_delivery: false,
    };
    let rows: Vec<_> = items.iter().map(|w| build(w, &facts, &opts)).collect();
    let row = |s: &str| {
        let id = &goal_for(&items, s).id;
        rows.iter().find(|r| &r.goal_id == id).unwrap()
    };

    let done = row("survives");
    assert_eq!(done.outcome, "done_verified");
    assert_eq!(done.outcome_source, "jev");
    assert_eq!((done.commits, done.landed_commits), (1, 1));
    assert_eq!(done.survived, Some(true));
    assert_eq!(
        (done.survived_7d, done.survived_30d),
        (Some(true), Some(true))
    );
    assert_eq!(done.survival_reason, "survived 30 days");
    assert_eq!(done.tools, vec!["codex".to_string()]);
    assert_eq!(done.primary_model.as_deref(), Some("gpt-5"));
    assert_eq!(done.tokens, 100);

    let reverted = row("reverted");
    assert_eq!(reverted.outcome, "done_unverified");
    assert!(reverted.survival.reverted);
    assert_eq!(
        (reverted.survived, reverted.survival_reason.as_str()),
        (Some(false), "reverted within 30 days")
    );
    assert_eq!(reverted.survived_7d, Some(false));

    let partial = row("partial");
    assert_eq!(partial.outcome, "partial");
    assert_eq!(
        (partial.survived, partial.survival_reason.as_str()),
        (Some(false), "goal partial")
    );

    let abandoned = row("abandoned");
    assert_eq!(abandoned.outcome, "abandoned");
    assert_eq!(abandoned.landed_commits, 0);
    assert_eq!(abandoned.survived, Some(false));

    let nocode = row("nocode");
    assert_eq!(nocode.outcome, "done_unverified");
    assert_eq!(nocode.commits, 0);
    assert_eq!(
        (nocode.survived, nocode.survival_reason.as_str()),
        (None, "no code")
    );

    let s = summarize(&rows, &items);
    assert_eq!(s.goals, 5);
    assert_eq!((s.survived, s.not_survived, s.undecided), (1, 3, 1));
    assert_eq!(s.reconcile.tasks, 5);
    assert_eq!(s.reconcile.commits, 4);
    assert_eq!(s.reconcile.landed_commits, 3);
    assert_eq!(s.reconcile.reverted_commits, 1);
    assert_eq!(s.coverage.outcome_by_source.get("jev"), Some(&5));
    assert_eq!(s.coverage.with_commits, 4);
    assert_eq!(s.coverage.landed, 3);
    assert_eq!(s.by_tool.len(), 1);
    assert_eq!(s.by_tool[0].survived, 1);
    assert_eq!(s.overall.cost_per_surviving_goal, s.overall.cost_usd);
    Ok(())
}

#[test]
fn bug_fix_from_outside_within_thirty_days_of_landing_means_not_survived() -> Result<()> {
    use super::lifecycle::{Facts, Options, build};
    let (_c, mut items) = lifecycle_fixture()?;
    give_commits(&mut items, "survives", &["a1"]);
    let w = goal_for(&items, "survives");
    let mut facts = Facts::default();
    facts.commits.insert(
        "a1".into(),
        landed_commit(
            "2026-10-01T11:00:00Z",
            None,
            Some(("other", "2026-10-20T00:00:00Z")),
        ),
    );
    let opts = Options {
        now_ms: at_ms("2026-12-01T00:00:00Z"),
        refresh_delivery: false,
    };
    let r = build(w, &facts, &opts);
    assert_eq!((r.survival.bug_fix_7d, r.survival.bug_fix_30d), (0, 1));
    assert_eq!((r.survived_7d, r.survived_30d), (Some(true), Some(false)));
    assert_eq!(r.survival_reason, "bug-fix follow-up within 30 days");
    // Ten days after landing the 30-day window is still open; the 7-day verdict stands in.
    facts.commits.get_mut("a1").unwrap().first_bug_fix = None;
    let young = Options {
        now_ms: at_ms("2026-10-11T11:00:00Z"),
        refresh_delivery: false,
    };
    let r = build(w, &facts, &young);
    assert_eq!((r.survived_7d, r.survived_30d), (Some(true), None));
    assert_eq!(r.survival_reason, "survived 10 days so far");
    Ok(())
}

#[test]
fn own_fixups_pre_landing_fixes_and_late_reverts_do_not_fail_survival() -> Result<()> {
    use super::lifecycle::{Facts, Options, build};
    let (_c, mut items) = lifecycle_fixture()?;
    // a1 is fixed by a2, a commit of the same goal; b1 was fixed before it landed;
    // c1 was reverted three months after landing.
    give_commits(&mut items, "survives", &["a1", "a2", "b1", "c1"]);
    let w = goal_for(&items, "survives");
    let mut facts = Facts::default();
    facts.commits.insert(
        "a1".into(),
        landed_commit(
            "2026-10-01T11:00:00Z",
            None,
            Some(("a2", "2026-10-03T00:00:00Z")),
        ),
    );
    facts.commits.insert(
        "a2".into(),
        landed_commit("2026-10-03T00:00:00Z", None, None),
    );
    let mut b1 = landed_commit(
        "2026-10-05T00:00:00Z",
        None,
        Some(("outside", "2026-10-02T00:00:00Z")),
    );
    b1.committed_at = Some(at_ms("2026-10-01T12:00:00Z"));
    facts.commits.insert("b1".into(), b1);
    facts.commits.insert(
        "c1".into(),
        landed_commit("2026-10-01T11:00:00Z", Some("2027-01-05T00:00:00Z"), None),
    );
    let opts = Options {
        now_ms: at_ms("2027-02-01T00:00:00Z"),
        refresh_delivery: false,
    };
    let r = build(w, &facts, &opts);
    assert_eq!((r.survival.bug_fix_7d, r.survival.bug_fix_30d), (0, 0));
    assert!(r.survival.reverted);
    assert_eq!((r.survival.reverted_7d, r.survival.reverted_30d), (0, 0));
    assert_eq!(
        (r.survived, r.survival_reason.as_str()),
        (Some(true), "survived 30 days")
    );
    Ok(())
}

#[test]
fn lifecycle_takes_pr_release_and_deployment_from_goal_delivery() -> Result<()> {
    use super::goal_delivery::{
        CommitDelivery, DeploymentLink, PrLink, ReleaseLink, summarize as delivery,
    };
    use super::lifecycle::{Facts, Options, build};
    let (_c, mut items) = lifecycle_fixture()?;
    give_commits(&mut items, "survives", &["a1", "a2"]);
    let goal = goal_for(&items, "survives").id.clone();
    let mut facts = Facts::default();
    for sha in ["a1", "a2"] {
        facts.commits.insert(
            sha.into(),
            landed_commit("2026-10-01T11:00:00Z", None, None),
        );
    }
    let commit =
        |sha: &str, release: Option<(&str, &str, &str)>, deployed: Option<&str>| CommitDelivery {
            repo_key: "git:github.com/org/app".into(),
            commit_sha: sha.into(),
            landed: true,
            landed_at: Some("2026-10-01T11:00:00Z".into()),
            landing_sha: Some(sha.into()),
            pr_state: "merged".into(),
            pr: Some(PrLink {
                number: 7,
                state: "merged".into(),
                url: None,
                opened_at: Some("2026-10-01T10:30:00Z".into()),
                merged_at: Some("2026-10-01T11:00:00Z".into()),
                closed_at: None,
                source: "github_api".into(),
            }),
            release: release.map(|(kind, tag, at)| ReleaseLink {
                tag: tag.into(),
                kind: kind.into(),
                at: Some(at.into()),
                url: None,
            }),
            deployment: deployed.map(|at| DeploymentLink {
                id: "prod-1".into(),
                environment: "production".into(),
                at: at.into(),
                url: None,
            }),
        };
    facts.delivery.insert(
        goal.clone(),
        delivery(vec![
            commit(
                "a1",
                Some(("github_release", "v2", "2026-10-03T00:00:00Z")),
                None,
            ),
            commit(
                "a2",
                Some(("tag", "v1", "2026-10-02T00:00:00Z")),
                Some("2026-10-04T00:00:00Z"),
            ),
        ]),
    );
    let opts = Options {
        now_ms: at_ms("2026-12-01T00:00:00Z"),
        refresh_delivery: false,
    };
    let row = build(goal_for(&items, "survives"), &facts, &opts);
    // Both commits went through one PR; it counts once.
    assert_eq!(row.pull_requests.len(), 1);
    assert_eq!(row.pull_requests[0].number, 7);
    assert!(row.pull_requests[0].merged);
    assert_eq!(row.pr_lookups, 2);
    // The earliest of the tags, GitHub releases and deployments wins.
    let released = row.released.expect("released");
    assert_eq!(released.via, "tag:v1");
    assert_eq!(
        released.at.as_deref().and_then(super::structure::parse_ts),
        Some(at_ms("2026-10-02T00:00:00Z"))
    );
    // Without PR evidence, the PR stages come from the commits' PR, same rules.
    let cy = &row.cycle;
    assert_eq!(cy.pr_source.as_deref(), Some("commit_lookup"));
    assert_eq!(cy.pr_lead_minutes, Some(30.0));
    // The PR was opened before the commits it holds were made: no time to PR.
    assert_eq!(cy.time_to_pr_minutes, None);
    // Merged 2026-10-01 11:00, first deployed 2026-10-04 00:00.
    assert_eq!(cy.deployment_lag_minutes, Some(61.0 * 60.0));
    // First prompt 2026-10-01 10:00 to that deployment.
    assert_eq!(cy.delivery_lead_minutes, Some(62.0 * 60.0));
    // A goal with no delivery links has no PR and no release.
    let other = build(goal_for(&items, "reverted"), &facts, &opts);
    assert!(other.pull_requests.is_empty() && other.released.is_none());
    assert_eq!(other.cycle.pr_source, None);
    assert_eq!(other.cycle.pr_lead_minutes, None);
    Ok(())
}

#[test]
fn lifecycle_work_stage_matches_trends_cycle_time() -> Result<()> {
    let c = db()?;
    // 20, 40 and 90 minutes from first prompt to done; the 90-minute one is
    // one long idle gap, so its active time is 0.
    for (id, end) in [
        ("short", "2026-10-01T10:20:00Z"),
        ("medium", "2026-10-01T10:40:00Z"),
        ("long", "2026-10-01T11:30:00Z"),
    ] {
        session(&c, id, "2026-10-01T10:00:00Z", end, 100)?;
        finish(&c, id, "feature")?;
    }
    let r = trends::report_at(&c, &opts("2026-10-01", "2026-10-01"), at())?;
    let p = &r.periods[0];
    assert_eq!(p.cycle_minutes.samples, 3);
    let mut items = work::items(&c)?;
    // One commit mid-work, one after done.
    give_commits(&mut items, "short", &["s1"]);
    give_commits(&mut items, "medium", &["m1"]);
    let opts = super::lifecycle::Options {
        now_ms: at().timestamp_millis(),
        refresh_delivery: false,
    };
    let mut facts = super::lifecycle::Facts::default();
    facts.commits.insert(
        "s1".into(),
        landed_commit("2026-10-01T10:10:00Z", None, None),
    );
    facts.commits.insert(
        "m1".into(),
        landed_commit("2026-10-01T10:50:00Z", None, None),
    );
    let rows: Vec<_> = items
        .iter()
        .map(|w| super::lifecycle::build(w, &facts, &opts))
        .collect();
    let s = super::lifecycle::summarize(&rows, &items);
    let work = &s.overall.cycle.work;
    assert_eq!(work.goals, p.cycle_minutes.samples);
    assert_eq!(work.median_minutes, p.cycle_minutes.median);
    assert_eq!(work.median_minutes, Some(40.0));
    let active = &s.overall.cycle.work_active;
    assert_eq!(active.goals, p.active_minutes.samples);
    assert_eq!(active.median_minutes, p.active_minutes.median);
    // Per goal too, not only the median.
    let mut ours: Vec<_> = rows.iter().filter_map(|r| r.cycle.work_minutes).collect();
    ours.sort_by(f64::total_cmp);
    assert_eq!(ours, vec![20.0, 40.0, 90.0]);
    // to_commit starts at the same done time the work stage ends at.
    let to_commit = |id: &str| {
        let goal = goal_for(&items, id).id.clone();
        rows.iter()
            .find(|r| r.goal_id == goal)
            .unwrap()
            .cycle
            .to_commit_minutes
    };
    assert_eq!(to_commit("short"), Some(0.0));
    assert_eq!(to_commit("medium"), Some(10.0));
    assert_eq!(to_commit("long"), None);
    Ok(())
}
