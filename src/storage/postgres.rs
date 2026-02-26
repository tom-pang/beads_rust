//! PostgreSQL storage implementation for `beads_rust`.

use crate::error::{BeadsError, Result};
use crate::model::{
    Comment, Dependency, DependencyType, Event, EventType, Issue, IssueType, Priority, Status,
};
use crate::storage::events;
use crate::storage::schema::apply_schema;
use chrono::{DateTime, Utc};
use postgres::types::ToSql;
use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;
use std::path::PathBuf;

// ---------------------------------------------------------------------------
// Helper: Dynamic query builder with numbered $N params
// ---------------------------------------------------------------------------

struct QueryBuilder {
    sql: String,
    params: Vec<Box<dyn ToSql + Sync>>,
    count: usize,
}

impl QueryBuilder {
    fn new(base: &str) -> Self {
        Self {
            sql: base.to_string(),
            params: Vec::new(),
            count: 0,
        }
    }

    fn push<T: ToSql + Sync + 'static>(&mut self, val: T) -> String {
        self.count += 1;
        self.params.push(Box::new(val));
        format!("${}", self.count)
    }

    fn push_str(&mut self, s: &str) {
        self.sql.push_str(s);
    }

    fn refs(&self) -> Vec<&(dyn ToSql + Sync)> {
        self.params.iter().map(|p| p.as_ref()).collect()
    }
}

// ---------------------------------------------------------------------------
// Filter / update structs (public API)
// ---------------------------------------------------------------------------

/// Filters for listing issues.
#[derive(Debug, Default, Clone)]
pub struct ListFilters {
    pub statuses: Option<Vec<Status>>,
    pub types: Option<Vec<IssueType>>,
    pub priorities: Option<Vec<Priority>>,
    pub assignee: Option<String>,
    pub unassigned: bool,
    pub include_closed: bool,
    pub include_deferred: bool,
    pub include_templates: bool,
    pub title_contains: Option<String>,
    pub limit: Option<usize>,
    pub sort: Option<String>,
    pub reverse: bool,
    pub labels: Option<Vec<String>>,
    pub labels_or: Option<Vec<String>>,
    pub updated_before: Option<DateTime<Utc>>,
    pub updated_after: Option<DateTime<Utc>>,
}

/// Filters for ready work.
#[derive(Debug, Default, Clone)]
pub struct ReadyFilters {
    pub assignee: Option<String>,
    pub unassigned: bool,
    pub labels_and: Vec<String>,
    pub labels_or: Vec<String>,
    pub types: Option<Vec<IssueType>>,
    pub priorities: Option<Vec<Priority>>,
    pub include_deferred: bool,
    pub limit: Option<usize>,
    pub parent: Option<String>,
    pub recursive: bool,
}

/// Sort policy for ready work.
#[derive(Debug, Clone, Copy, Default)]
pub enum ReadySortPolicy {
    #[default]
    Hybrid,
    Priority,
    Oldest,
}

/// Fields to update on an issue.
#[derive(Debug, Default, Clone)]
pub struct IssueUpdate {
    pub title: Option<String>,
    pub description: Option<Option<String>>,
    pub design: Option<Option<String>>,
    pub acceptance_criteria: Option<Option<String>>,
    pub notes: Option<Option<String>>,
    pub status: Option<Status>,
    pub priority: Option<Priority>,
    pub issue_type: Option<IssueType>,
    pub assignee: Option<Option<String>>,
    pub owner: Option<Option<String>>,
    pub estimated_minutes: Option<Option<i32>>,
    pub due_at: Option<Option<DateTime<Utc>>>,
    pub defer_until: Option<Option<DateTime<Utc>>>,
    pub external_ref: Option<Option<String>>,
    pub closed_at: Option<Option<DateTime<Utc>>>,
    pub close_reason: Option<Option<String>>,
    pub closed_by_session: Option<Option<String>>,
    pub deleted_at: Option<Option<DateTime<Utc>>>,
    pub deleted_by: Option<Option<String>>,
    pub delete_reason: Option<Option<String>>,
    pub skip_cache_rebuild: bool,
    pub expect_unassigned: bool,
    pub claim_exclusive: bool,
    pub claim_actor: Option<String>,
}

impl IssueUpdate {
    /// Returns true if no fields would be updated.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.title.is_none()
            && self.description.is_none()
            && self.design.is_none()
            && self.acceptance_criteria.is_none()
            && self.notes.is_none()
            && self.status.is_none()
            && self.priority.is_none()
            && self.issue_type.is_none()
            && self.assignee.is_none()
            && self.owner.is_none()
            && self.estimated_minutes.is_none()
            && self.due_at.is_none()
            && self.defer_until.is_none()
            && self.external_ref.is_none()
            && self.closed_at.is_none()
            && self.close_reason.is_none()
            && self.closed_by_session.is_none()
            && self.deleted_at.is_none()
            && self.deleted_by.is_none()
            && self.delete_reason.is_none()
            && !self.expect_unassigned
    }
}

// ---------------------------------------------------------------------------
// Mutation context
// ---------------------------------------------------------------------------

pub struct MutationContext {
    pub op_name: String,
    pub actor: String,
    pub events: Vec<Event>,
    pub dirty_ids: HashSet<String>,
    pub invalidate_blocked_cache: bool,
}

impl MutationContext {
    fn new(op: &str, actor: &str) -> Self {
        Self {
            op_name: op.to_string(),
            actor: actor.to_string(),
            events: Vec::new(),
            dirty_ids: HashSet::new(),
            invalidate_blocked_cache: false,
        }
    }

    pub fn mark_dirty(&mut self, id: &str) {
        self.dirty_ids.insert(id.to_string());
    }

    pub fn invalidate_cache(&mut self) {
        self.invalidate_blocked_cache = true;
    }

    pub fn record_event(&mut self, event_type: EventType, issue_id: &str, comment: Option<String>) {
        self.events.push(Event {
            id: 0,
            issue_id: issue_id.to_string(),
            event_type,
            actor: self.actor.clone(),
            old_value: None,
            new_value: None,
            comment,
            created_at: Utc::now(),
        });
    }

    pub fn record_field_change(
        &mut self,
        event_type: EventType,
        issue_id: &str,
        old_value: Option<String>,
        new_value: Option<String>,
        comment: Option<String>,
    ) {
        self.events.push(Event {
            id: 0,
            issue_id: issue_id.to_string(),
            event_type,
            actor: self.actor.clone(),
            old_value,
            new_value,
            comment,
            created_at: Utc::now(),
        });
    }
}

// ---------------------------------------------------------------------------
// PgStorage
// ---------------------------------------------------------------------------

pub struct PgStorage {
    client: postgres::Client,
}

impl std::fmt::Debug for PgStorage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PgStorage").finish()
    }
}

fn empty_to_none(s: &str) -> Option<String> {
    if s.is_empty() { None } else { Some(s.to_string()) }
}

fn escape_like_pattern(s: &str) -> String {
    s.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_")
}

const ISSUE_COLS: &str = r"id, content_hash, title, description, design, acceptance_criteria, notes,
    status, priority, issue_type, assignee, owner, estimated_minutes,
    created_at, created_by, updated_at, closed_at, close_reason, closed_by_session,
    due_at, defer_until, external_ref, source_system, source_repo,
    deleted_at, deleted_by, delete_reason, original_type,
    compaction_level, compacted_at, compacted_at_commit, original_size,
    sender, ephemeral, pinned, is_template";

impl PgStorage {
    // -----------------------------------------------------------------------
    // Constructors
    // -----------------------------------------------------------------------

    /// Connect to a PostgreSQL database and apply schema.
    pub fn connect(url: &str) -> Result<Self> {
        let mut client = postgres::Client::connect(url, postgres::NoTls)?;
        apply_schema(&mut client)?;
        Ok(Self { client })
    }

    /// Create from an existing client (schema is applied).
    pub fn from_client(mut client: postgres::Client) -> Result<Self> {
        apply_schema(&mut client)?;
        Ok(Self { client })
    }

    // -----------------------------------------------------------------------
    // Raw query access (for doctor.rs etc.)
    // -----------------------------------------------------------------------

    pub fn query_raw(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<postgres::Row>> {
        Ok(self.client.query(sql, params)?)
    }

    // -----------------------------------------------------------------------
    // Mutation wrapper
    // -----------------------------------------------------------------------

    pub fn mutate<F, R>(&mut self, op: &str, actor: &str, mut f: F) -> Result<R>
    where
        F: FnMut(&mut postgres::Transaction<'_>, &mut MutationContext) -> Result<R>,
    {
        let mut tx = self.client.transaction()?;
        let mut ctx = MutationContext::new(op, actor);

        let result = f(&mut tx, &mut ctx)?;

        // Write events
        for event in &ctx.events {
            let etype = event.event_type.as_str().to_string();
            tx.execute(
                "INSERT INTO events (issue_id, event_type, actor, old_value, new_value, comment, created_at)
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
                &[
                    &event.issue_id,
                    &etype,
                    &event.actor,
                    &event.old_value as &(dyn ToSql + Sync),
                    &event.new_value as &(dyn ToSql + Sync),
                    &event.comment as &(dyn ToSql + Sync),
                    &event.created_at,
                ],
            )?;
        }

        // Mark dirty (upsert)
        let now = Utc::now();
        for id in &ctx.dirty_ids {
            tx.execute(
                "INSERT INTO dirty_issues (issue_id, marked_at) VALUES ($1, $2)
                 ON CONFLICT (issue_id) DO UPDATE SET marked_at = $2",
                &[id, &now],
            )?;
        }

        // Rebuild blocked cache if invalidated
        if ctx.invalidate_blocked_cache {
            Self::rebuild_blocked_cache_impl(&mut tx)?;
        }

        tx.commit()?;
        Ok(result)
    }

    // -----------------------------------------------------------------------
    // Issue CRUD
    // -----------------------------------------------------------------------

    pub fn create_issue(&mut self, issue: &Issue, actor: &str) -> Result<()> {
        // Check for duplicate ID
        if self.id_exists(&issue.id)? {
            return Err(BeadsError::DuplicateId {
                id: issue.id.clone(),
            });
        }

        let content_hash = issue.compute_content_hash();

        self.mutate("create_issue", actor, |tx, ctx| {
            tx.execute(
                &format!(
                    "INSERT INTO issues ({ISSUE_COLS})
                     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36)"
                ),
                &[
                    &issue.id,
                    &content_hash as &(dyn ToSql + Sync),
                    &issue.title,
                    &issue.description.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.design.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.acceptance_criteria.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.notes.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.status.as_str() as &(dyn ToSql + Sync),
                    &issue.priority.0 as &(dyn ToSql + Sync),
                    &issue.issue_type.as_str() as &(dyn ToSql + Sync),
                    &issue.assignee as &(dyn ToSql + Sync),
                    &issue.owner.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.estimated_minutes as &(dyn ToSql + Sync),
                    &issue.created_at as &(dyn ToSql + Sync),
                    &issue.created_by.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.updated_at as &(dyn ToSql + Sync),
                    &issue.closed_at as &(dyn ToSql + Sync),
                    &issue.close_reason.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.closed_by_session.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.due_at as &(dyn ToSql + Sync),
                    &issue.defer_until as &(dyn ToSql + Sync),
                    &issue.external_ref as &(dyn ToSql + Sync),
                    &issue.source_system.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.source_repo.as_deref().unwrap_or(".") as &(dyn ToSql + Sync),
                    &issue.deleted_at as &(dyn ToSql + Sync),
                    &issue.deleted_by.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.delete_reason.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.original_type.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.compaction_level as &(dyn ToSql + Sync),
                    &issue.compacted_at as &(dyn ToSql + Sync),
                    &issue.compacted_at_commit.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.original_size as &(dyn ToSql + Sync),
                    &issue.sender.as_deref().unwrap_or("") as &(dyn ToSql + Sync),
                    &issue.ephemeral as &(dyn ToSql + Sync),
                    &issue.pinned as &(dyn ToSql + Sync),
                    &issue.is_template as &(dyn ToSql + Sync),
                ],
            )?;

            // Labels
            for label in &issue.labels {
                tx.execute(
                    "INSERT INTO labels (issue_id, label) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&issue.id, label],
                )?;
            }

            // Dependencies
            for dep in &issue.dependencies {
                tx.execute(
                    "INSERT INTO dependencies (issue_id, depends_on_id, type, created_at, created_by, metadata, thread_id)
                     VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING",
                    &[
                        &dep.issue_id, &dep.depends_on_id, &dep.dep_type.as_str(),
                        &dep.created_at, &dep.created_by as &(dyn ToSql + Sync),
                        &dep.metadata as &(dyn ToSql + Sync),
                        &dep.thread_id as &(dyn ToSql + Sync),
                    ],
                )?;
            }

            // Comments
            for comment in &issue.comments {
                tx.execute(
                    "INSERT INTO comments (issue_id, author, text, created_at) VALUES ($1, $2, $3, $4)",
                    &[&issue.id, &comment.author, &comment.body, &comment.created_at],
                )?;
            }

            ctx.record_event(EventType::Created, &issue.id, None);
            ctx.mark_dirty(&issue.id);
            ctx.invalidate_cache();

            Ok(())
        })
    }

    #[allow(clippy::too_many_lines)]
    pub fn update_issue(&mut self, id: &str, updates: &IssueUpdate, actor: &str) -> Result<Issue> {
        let mut issue = self
            .get_issue(id)?
            .ok_or_else(|| BeadsError::IssueNotFound { id: id.to_string() })?;

        self.mutate("update_issue", actor, |tx, ctx| {
            // Atomic claim guard
            if updates.expect_unassigned || updates.claim_exclusive {
                let row = tx.query_one("SELECT assignee FROM issues WHERE id = $1", &[&id])?;
                let current: Option<String> = row.get(0);
                let current = current.as_deref().and_then(|s| if s.is_empty() { None } else { Some(s) });
                if updates.expect_unassigned && current.is_some() {
                    return Err(BeadsError::AlreadyAssigned {
                        id: id.to_string(),
                        assignee: current.unwrap_or("unknown").to_string(),
                    });
                }
                if updates.claim_exclusive {
                    if let Some(ref claim_actor) = updates.claim_actor {
                        if current.is_some() && current != Some(claim_actor.as_str()) {
                            return Err(BeadsError::AlreadyAssigned {
                                id: id.to_string(),
                                assignee: current.unwrap_or("unknown").to_string(),
                            });
                        }
                    }
                }
            }

            let mut qb = QueryBuilder::new("UPDATE issues SET ");
            let mut first = true;

            // Title
            if let Some(ref title) = updates.title {
                issue.title.clone_from(title);
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(title.clone());
                let _ = write!(qb.sql, "title = {p}");
            }

            // Text fields (use empty string for None for bd compat)
            macro_rules! set_text_opt {
                ($field:ident, $col:literal) => {
                    if let Some(ref val) = updates.$field {
                        issue.$field.clone_from(val);
                        if !first { qb.push_str(", "); } first = false;
                        let p = qb.push(val.as_deref().unwrap_or("").to_string());
                        let _ = write!(qb.sql, "{} = {}", $col, p);
                    }
                };
            }

            set_text_opt!(description, "description");
            set_text_opt!(design, "design");
            set_text_opt!(acceptance_criteria, "acceptance_criteria");
            set_text_opt!(notes, "notes");

            // Status
            if let Some(ref status) = updates.status {
                let old_status = issue.status.as_str().to_string();
                issue.status.clone_from(status);
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(status.as_str().to_string());
                let _ = write!(qb.sql, "status = {p}");
                ctx.record_field_change(EventType::StatusChanged, id, Some(old_status), Some(status.as_str().to_string()), None);

                if *status == Status::Closed {
                    let reason = updates.close_reason.as_ref().and_then(Clone::clone);
                    ctx.record_event(EventType::Closed, id, reason);
                    if updates.closed_at.is_none() && issue.closed_at.is_none() {
                        let now = Utc::now();
                        issue.closed_at = Some(now);
                        if !first { qb.push_str(", "); } first = false;
                        let p = qb.push(now);
                        let _ = write!(qb.sql, "closed_at = {p}");
                    }
                } else if issue.closed_at.is_some() && updates.closed_at.is_none() {
                    issue.closed_at = None;
                    qb.push_str(if first { "" } else { ", " });
                    first = false;
                    qb.push_str("closed_at = NULL");
                }

                if !updates.skip_cache_rebuild {
                    ctx.invalidate_cache();
                }
            }

            // Priority
            if let Some(priority) = updates.priority {
                let old_priority = issue.priority.0;
                issue.priority = priority;
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(priority.0);
                let _ = write!(qb.sql, "priority = {p}");
                if priority.0 != old_priority {
                    ctx.record_field_change(EventType::PriorityChanged, id, Some(old_priority.to_string()), Some(priority.0.to_string()), None);
                }
            }

            // Issue type
            if let Some(ref issue_type) = updates.issue_type {
                issue.issue_type.clone_from(issue_type);
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(issue_type.as_str().to_string());
                let _ = write!(qb.sql, "issue_type = {p}");
            }

            // Assignee (nullable)
            if let Some(ref assignee_opt) = updates.assignee {
                let old_assignee = issue.assignee.clone();
                issue.assignee.clone_from(assignee_opt);
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(assignee_opt.clone() as Option<String>);
                let _ = write!(qb.sql, "assignee = {p}");
                if old_assignee != *assignee_opt {
                    ctx.record_field_change(EventType::AssigneeChanged, id, old_assignee, assignee_opt.clone(), None);
                }
            }

            // Owner
            if let Some(ref val) = updates.owner {
                issue.owner.clone_from(val);
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(val.as_deref().unwrap_or("").to_string());
                let _ = write!(qb.sql, "owner = {p}");
            }

            // Estimated minutes
            if let Some(ref val) = updates.estimated_minutes {
                issue.estimated_minutes = *val;
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(*val as Option<i32>);
                let _ = write!(qb.sql, "estimated_minutes = {p}");
            }

            // External ref
            if let Some(ref val) = updates.external_ref {
                issue.external_ref.clone_from(val);
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(val.clone() as Option<String>);
                let _ = write!(qb.sql, "external_ref = {p}");
            }

            // Close reason
            if let Some(ref val) = updates.close_reason {
                issue.close_reason.clone_from(val);
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(val.as_deref().unwrap_or("").to_string());
                let _ = write!(qb.sql, "close_reason = {p}");
            }

            // Closed by session
            if let Some(ref val) = updates.closed_by_session {
                issue.closed_by_session.clone_from(val);
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(val.as_deref().unwrap_or("").to_string());
                let _ = write!(qb.sql, "closed_by_session = {p}");
            }

            // Tombstone fields
            if let Some(ref val) = updates.deleted_at {
                issue.deleted_at = *val;
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(*val as Option<DateTime<Utc>>);
                let _ = write!(qb.sql, "deleted_at = {p}");
            }
            if let Some(ref val) = updates.deleted_by {
                issue.deleted_by.clone_from(val);
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(val.as_deref().unwrap_or("").to_string());
                let _ = write!(qb.sql, "deleted_by = {p}");
            }
            if let Some(ref val) = updates.delete_reason {
                issue.delete_reason.clone_from(val);
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(val.as_deref().unwrap_or("").to_string());
                let _ = write!(qb.sql, "delete_reason = {p}");
            }

            // Date fields
            if let Some(ref val) = updates.due_at {
                issue.due_at = *val;
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(*val as Option<DateTime<Utc>>);
                let _ = write!(qb.sql, "due_at = {p}");
            }
            if let Some(ref val) = updates.defer_until {
                issue.defer_until = *val;
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(*val as Option<DateTime<Utc>>);
                let _ = write!(qb.sql, "defer_until = {p}");
            }
            if let Some(ref val) = updates.closed_at {
                issue.closed_at = *val;
                if !first { qb.push_str(", "); } first = false;
                let p = qb.push(*val as Option<DateTime<Utc>>);
                let _ = write!(qb.sql, "closed_at = {p}");
            }

            // Always update updated_at and content_hash
            if !first { qb.push_str(", "); }
            let p = qb.push(Utc::now());
            let _ = write!(qb.sql, "updated_at = {p}");

            let new_hash = issue.compute_content_hash();
            let p = qb.push(new_hash);
            let _ = write!(qb.sql, ", content_hash = {p}");

            let p = qb.push(id.to_string());
            let _ = write!(qb.sql, " WHERE id = {p}");

            tx.execute(&qb.sql, &qb.refs())?;
            ctx.mark_dirty(id);

            Ok(())
        })?;

        self.get_issue(id)?
            .ok_or_else(|| BeadsError::IssueNotFound { id: id.to_string() })
    }

    pub fn delete_issue(
        &mut self,
        id: &str,
        actor: &str,
        reason: &str,
        deleted_at: Option<DateTime<Utc>>,
    ) -> Result<Issue> {
        let issue = self
            .get_issue(id)?
            .ok_or_else(|| BeadsError::IssueNotFound { id: id.to_string() })?;

        let original_type = issue.issue_type.as_str().to_string();
        let timestamp = deleted_at.unwrap_or_else(Utc::now);

        self.mutate("delete_issue", actor, |tx, ctx| {
            tx.execute(
                "UPDATE issues SET status = 'tombstone', deleted_at = $1, deleted_by = $2,
                 delete_reason = $3, original_type = $4, updated_at = $5 WHERE id = $6",
                &[&timestamp, &actor, &reason, &original_type.as_str(), &Utc::now(), &id],
            )?;
            ctx.record_event(EventType::Deleted, id, Some(format!("Deleted issue: {reason}")));
            ctx.mark_dirty(id);
            ctx.invalidate_cache();
            Ok(())
        })?;

        self.get_issue(id)?
            .ok_or_else(|| BeadsError::IssueNotFound { id: id.to_string() })
    }

    // -----------------------------------------------------------------------
    // Issue reads
    // -----------------------------------------------------------------------

    pub fn get_issue(&mut self, id: &str) -> Result<Option<Issue>> {
        let rows = self.client.query(
            &format!("SELECT {ISSUE_COLS} FROM issues WHERE id = $1"),
            &[&id],
        )?;
        match rows.first() {
            Some(row) => Ok(Some(Self::issue_from_row(row)?)),
            None => Ok(None),
        }
    }

    pub fn get_issues_by_ids(&mut self, ids: &[String]) -> Result<Vec<Issue>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut issues = Vec::new();
        for chunk in ids.chunks(5000) {
            let mut qb = QueryBuilder::new(&format!("SELECT {ISSUE_COLS} FROM issues WHERE id IN ("));
            for (i, id) in chunk.iter().enumerate() {
                if i > 0 { qb.push_str(", "); }
                let p = qb.push(id.clone());
                qb.push_str(&p);
            }
            qb.push_str(")");
            let rows = self.client.query(&qb.sql, &qb.refs())?;
            for row in &rows {
                issues.push(Self::issue_from_row(row)?);
            }
        }
        Ok(issues)
    }

    #[allow(clippy::too_many_lines)]
    pub fn list_issues(&mut self, filters: &ListFilters) -> Result<Vec<Issue>> {
        let mut qb = QueryBuilder::new(&format!(
            "SELECT {ISSUE_COLS} FROM issues WHERE 1=1"
        ));

        Self::apply_list_filters(&mut qb, filters);

        // Sort
        if let Some(ref sort_field) = filters.sort {
            let order = if filters.reverse { "DESC" } else { "ASC" };
            match sort_field.as_str() {
                "priority" => {
                    let sec = if filters.reverse { "ASC" } else { "DESC" };
                    let _ = write!(qb.sql, " ORDER BY priority {order}, created_at {sec}");
                }
                "created_at" | "created" => {
                    let o = if filters.reverse { "ASC" } else { "DESC" };
                    let _ = write!(qb.sql, " ORDER BY created_at {o}");
                }
                "updated_at" | "updated" => {
                    let o = if filters.reverse { "ASC" } else { "DESC" };
                    let _ = write!(qb.sql, " ORDER BY updated_at {o}");
                }
                "title" => {
                    let _ = write!(qb.sql, " ORDER BY LOWER(title) {order}");
                }
                _ => qb.push_str(" ORDER BY priority ASC, created_at DESC"),
            }
        } else if filters.reverse {
            qb.push_str(" ORDER BY priority DESC, created_at ASC");
        } else {
            qb.push_str(" ORDER BY priority ASC, created_at DESC");
        }

        if let Some(limit) = filters.limit {
            if limit > 0 {
                let p = qb.push(limit as i64);
                let _ = write!(qb.sql, " LIMIT {p}");
            }
        }

        let rows = self.client.query(&qb.sql, &qb.refs())?;
        rows.iter().map(Self::issue_from_row).collect()
    }

    #[allow(clippy::too_many_lines)]
    pub fn search_issues(&mut self, query: &str, filters: &ListFilters) -> Result<Vec<Issue>> {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return Ok(Vec::new());
        }

        let mut qb = QueryBuilder::new(&format!("SELECT {ISSUE_COLS} FROM issues WHERE 1=1"));

        let escaped = escape_like_pattern(trimmed);
        let pattern = format!("%{escaped}%");
        let p1 = qb.push(pattern.clone());
        let p2 = qb.push(pattern.clone());
        let p3 = qb.push(pattern);
        let _ = write!(qb.sql, " AND (title LIKE {p1} ESCAPE '\\' OR description LIKE {p2} ESCAPE '\\' OR id LIKE {p3} ESCAPE '\\')");

        Self::apply_list_filters(&mut qb, filters);
        qb.push_str(" ORDER BY priority ASC, created_at DESC");

        if let Some(limit) = filters.limit {
            if limit > 0 {
                let p = qb.push(limit as i64);
                let _ = write!(qb.sql, " LIMIT {p}");
            }
        }

        let rows = self.client.query(&qb.sql, &qb.refs())?;
        rows.iter().map(Self::issue_from_row).collect()
    }

    #[allow(clippy::too_many_lines)]
    pub fn get_ready_issues(&mut self, filters: &ReadyFilters, sort: ReadySortPolicy) -> Result<Vec<Issue>> {
        let mut qb = QueryBuilder::new(&format!("SELECT {ISSUE_COLS} FROM issues WHERE 1=1"));

        if filters.include_deferred {
            qb.push_str(" AND status IN ('open', 'in_progress', 'deferred')");
        } else {
            qb.push_str(" AND status IN ('open', 'in_progress')");
        }

        qb.push_str(" AND NOT EXISTS (SELECT 1 FROM blocked_issues_cache WHERE issue_id = issues.id)");

        if !filters.include_deferred {
            qb.push_str(" AND (defer_until IS NULL OR defer_until <= NOW())");
        }

        qb.push_str(" AND (pinned = FALSE OR pinned IS NULL)");
        qb.push_str(" AND (ephemeral = FALSE OR ephemeral IS NULL)");
        qb.push_str(" AND id NOT LIKE '%-wisp-%'");
        qb.push_str(" AND (is_template = FALSE OR is_template IS NULL)");

        if let Some(ref types) = filters.types {
            if !types.is_empty() {
                qb.push_str(" AND issue_type IN (");
                for (i, t) in types.iter().enumerate() {
                    if i > 0 { qb.push_str(", "); }
                    let p = qb.push(t.as_str().to_string());
                    qb.push_str(&p);
                }
                qb.push_str(")");
            }
        }

        if let Some(ref priorities) = filters.priorities {
            if !priorities.is_empty() {
                qb.push_str(" AND priority IN (");
                for (i, pr) in priorities.iter().enumerate() {
                    if i > 0 { qb.push_str(", "); }
                    let p = qb.push(pr.0);
                    qb.push_str(&p);
                }
                qb.push_str(")");
            }
        }

        if let Some(ref assignee) = filters.assignee {
            let p = qb.push(assignee.clone());
            let _ = write!(qb.sql, " AND assignee = {p}");
        }
        if filters.unassigned {
            qb.push_str(" AND assignee IS NULL");
        }

        for label in &filters.labels_and {
            let p = qb.push(label.clone());
            let _ = write!(qb.sql, " AND id IN (SELECT issue_id FROM labels WHERE label = {p})");
        }

        if !filters.labels_or.is_empty() {
            qb.push_str(" AND id IN (SELECT issue_id FROM labels WHERE label IN (");
            for (i, l) in filters.labels_or.iter().enumerate() {
                if i > 0 { qb.push_str(", "); }
                let p = qb.push(l.clone());
                qb.push_str(&p);
            }
            qb.push_str("))");
        }

        if let Some(ref parent_id) = filters.parent {
            if filters.recursive {
                let descendant_ids = self.collect_descendant_ids(parent_id)?;
                if descendant_ids.is_empty() {
                    qb.push_str(" AND 1 = 0");
                } else {
                    qb.push_str(" AND id IN (");
                    for (i, did) in descendant_ids.iter().enumerate() {
                        if i > 0 { qb.push_str(", "); }
                        let p = qb.push(did.clone());
                        qb.push_str(&p);
                    }
                    qb.push_str(")");
                }
            } else {
                let p = qb.push(parent_id.clone());
                let _ = write!(qb.sql, " AND id IN (SELECT issue_id FROM dependencies WHERE depends_on_id = {p} AND type = 'parent-child')");
            }
        }

        match sort {
            ReadySortPolicy::Hybrid => qb.push_str(" ORDER BY CASE WHEN priority <= 1 THEN 0 ELSE 1 END, created_at ASC"),
            ReadySortPolicy::Priority => qb.push_str(" ORDER BY priority ASC, created_at ASC"),
            ReadySortPolicy::Oldest => qb.push_str(" ORDER BY created_at ASC"),
        }

        if let Some(limit) = filters.limit {
            if limit > 0 {
                let p = qb.push(limit as i64);
                let _ = write!(qb.sql, " LIMIT {p}");
            }
        }

        let rows = self.client.query(&qb.sql, &qb.refs())?;
        rows.iter().map(Self::issue_from_row).collect()
    }

    // -----------------------------------------------------------------------
    // Blocked cache
    // -----------------------------------------------------------------------

    pub fn get_blocked_ids(&mut self) -> Result<HashSet<String>> {
        let rows = self.client.query("SELECT issue_id FROM blocked_issues_cache", &[])?;
        Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
    }

    pub fn get_blocked_by_blocks_deps_only(&mut self) -> Result<HashSet<String>> {
        let rows = self.client.query(
            r"SELECT DISTINCT d.issue_id
              FROM dependencies d
              LEFT JOIN issues blocker ON d.depends_on_id = blocker.id
              LEFT JOIN issues blocked ON d.issue_id = blocked.id
              WHERE d.type = 'blocks'
                AND blocker.status NOT IN ('closed', 'tombstone')
                AND blocked.status NOT IN ('closed', 'tombstone')",
            &[],
        )?;
        Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
    }

    pub fn is_blocked(&mut self, issue_id: &str) -> Result<bool> {
        let rows = self.client.query(
            "SELECT 1 FROM blocked_issues_cache WHERE issue_id = $1 LIMIT 1",
            &[&issue_id],
        )?;
        Ok(!rows.is_empty())
    }

    pub fn get_blockers(&mut self, issue_id: &str) -> Result<Vec<String>> {
        let rows = self.client.query(
            "SELECT blocked_by FROM blocked_issues_cache WHERE issue_id = $1",
            &[&issue_id],
        )?;
        match rows.first() {
            Some(row) => {
                let json: String = row.get(0);
                let blockers: Vec<String> = serde_json::from_str(&json).unwrap_or_default();
                Ok(blockers.into_iter().map(|b| b.split(':').next().unwrap_or(&b).to_string()).collect())
            }
            None => Ok(Vec::new()),
        }
    }

    #[allow(clippy::too_many_lines)]
    pub fn rebuild_blocked_cache(&mut self, force_rebuild: bool) -> Result<usize> {
        if !force_rebuild {
            return Ok(0);
        }
        let mut tx = self.client.transaction()?;
        let count = Self::rebuild_blocked_cache_impl(&mut tx)?;
        tx.commit()?;
        Ok(count)
    }

    #[allow(clippy::too_many_lines)]
    fn rebuild_blocked_cache_impl(tx: &mut postgres::Transaction<'_>) -> Result<usize> {
        const MAX_DEPTH: i32 = 50;

        tx.execute("DELETE FROM blocked_issues_cache", &[])?;

        let mut blocked_map: HashMap<String, Vec<String>> = HashMap::new();

        // Direct blocking dependencies
        let rows = tx.query(
            r"SELECT DISTINCT d.issue_id, d.depends_on_id || ':' || COALESCE(i.status, 'unknown')
              FROM dependencies d
              LEFT JOIN issues i ON d.depends_on_id = i.id
              WHERE d.type IN ('blocks', 'parent-child', 'conditional-blocks', 'waits-for')
                AND (i.status IS NULL OR i.status NOT IN ('closed', 'tombstone'))",
            &[],
        )?;

        for row in &rows {
            let issue_id: String = row.get(0);
            let blocker: String = row.get(1);
            blocked_map.entry(issue_id).or_default().push(blocker);
        }

        // Deferred parents block children
        let deferred_rows = tx.query(
            r"SELECT d.issue_id, d.depends_on_id || ':deferred'
              FROM dependencies d
              JOIN issues parent ON d.depends_on_id = parent.id
              WHERE d.type = 'parent-child' AND parent.status = 'deferred'",
            &[],
        )?;

        for row in &deferred_rows {
            let issue_id: String = row.get(0);
            let blocker: String = row.get(1);
            blocked_map.entry(issue_id).or_default().push(blocker);
        }

        // Transitive: children of blocked parents are also blocked
        let mut changed = true;
        let mut depth = 0;
        while changed && depth < MAX_DEPTH {
            changed = false;
            depth += 1;

            let parent_deps: Vec<(String, String)> = tx
                .query(
                    "SELECT d.issue_id, d.depends_on_id FROM dependencies d WHERE d.type = 'parent-child'",
                    &[],
                )?
                .iter()
                .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
                .collect();

            for (child_id, parent_id) in &parent_deps {
                if blocked_map.contains_key(parent_id) && !blocked_map.contains_key(child_id) {
                    let blocker = format!("{parent_id}:parent-blocked");
                    blocked_map.insert(child_id.clone(), vec![blocker]);
                    changed = true;
                }
            }
        }

        let count = blocked_map.len();
        let now = Utc::now();
        for (issue_id, blockers) in &blocked_map {
            let json = serde_json::to_string(blockers).unwrap_or_else(|_| "[]".to_string());
            tx.execute(
                "INSERT INTO blocked_issues_cache (issue_id, blocked_by, blocked_at) VALUES ($1, $2, $3)",
                &[issue_id, &json, &now],
            )?;
        }

        Ok(count)
    }

    // -----------------------------------------------------------------------
    // Labels
    // -----------------------------------------------------------------------

    pub fn get_labels(&mut self, issue_id: &str) -> Result<Vec<String>> {
        let rows = self.client.query(
            "SELECT label FROM labels WHERE issue_id = $1 ORDER BY label",
            &[&issue_id],
        )?;
        Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
    }

    pub fn add_label(&mut self, issue_id: &str, label: &str, actor: &str) -> Result<()> {
        self.mutate("add_label", actor, |tx, ctx| {
            tx.execute(
                "INSERT INTO labels (issue_id, label) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                &[&issue_id, &label],
            )?;
            ctx.record_event(EventType::LabelAdded, issue_id, Some(label.to_string()));
            ctx.mark_dirty(issue_id);
            Ok(())
        })
    }

    pub fn remove_label(&mut self, issue_id: &str, label: &str, actor: &str) -> Result<()> {
        self.mutate("remove_label", actor, |tx, ctx| {
            tx.execute(
                "DELETE FROM labels WHERE issue_id = $1 AND label = $2",
                &[&issue_id, &label],
            )?;
            ctx.record_event(EventType::LabelRemoved, issue_id, Some(label.to_string()));
            ctx.mark_dirty(issue_id);
            Ok(())
        })
    }

    // -----------------------------------------------------------------------
    // Dependencies
    // -----------------------------------------------------------------------

    pub fn get_dependencies(&mut self, issue_id: &str) -> Result<Vec<Dependency>> {
        let rows = self.client.query(
            "SELECT issue_id, depends_on_id, type, created_at, created_by, metadata, thread_id
             FROM dependencies WHERE issue_id = $1",
            &[&issue_id],
        )?;
        Ok(rows.iter().map(Self::dep_from_row).collect())
    }

    pub fn get_dependents(&mut self, issue_id: &str) -> Result<Vec<Dependency>> {
        let rows = self.client.query(
            "SELECT issue_id, depends_on_id, type, created_at, created_by, metadata, thread_id
             FROM dependencies WHERE depends_on_id = $1",
            &[&issue_id],
        )?;
        Ok(rows.iter().map(Self::dep_from_row).collect())
    }

    pub fn get_dependency_type(&mut self, issue_id: &str, depends_on_id: &str) -> Result<Option<DependencyType>> {
        let rows = self.client.query(
            "SELECT type FROM dependencies WHERE issue_id = $1 AND depends_on_id = $2",
            &[&issue_id, &depends_on_id],
        )?;
        Ok(rows.first().map(|r| r.get::<_, String>(0).parse::<DependencyType>().unwrap_or(DependencyType::Related)))
    }

    pub fn add_dependency(
        &mut self,
        issue_id: &str,
        depends_on_id: &str,
        dep_type: &DependencyType,
        actor: &str,
        metadata: Option<&str>,
        thread_id: Option<&str>,
    ) -> Result<()> {
        if dep_type.is_blocking() {
            if self.would_create_cycle(issue_id, depends_on_id, true)? {
                return Err(BeadsError::CyclicDependency {
                    issue_id: issue_id.to_string(),
                    depends_on_id: depends_on_id.to_string(),
                });
            }
        }

        self.mutate("add_dependency", actor, |tx, ctx| {
            let now = Utc::now();
            tx.execute(
                "INSERT INTO dependencies (issue_id, depends_on_id, type, created_at, created_by, metadata, thread_id)
                 VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING",
                &[
                    &issue_id, &depends_on_id, &dep_type.as_str(),
                    &now, &Some(actor) as &(dyn ToSql + Sync),
                    &metadata as &(dyn ToSql + Sync),
                    &thread_id as &(dyn ToSql + Sync),
                ],
            )?;
            ctx.record_event(EventType::DependencyAdded, issue_id,
                Some(format!("{} on {depends_on_id}", dep_type.as_str())));
            ctx.mark_dirty(issue_id);
            ctx.invalidate_cache();
            Ok(())
        })
    }

    pub fn remove_dependency(&mut self, issue_id: &str, depends_on_id: &str, actor: &str) -> Result<()> {
        self.mutate("remove_dependency", actor, |tx, ctx| {
            tx.execute(
                "DELETE FROM dependencies WHERE issue_id = $1 AND depends_on_id = $2",
                &[&issue_id, &depends_on_id],
            )?;
            ctx.record_event(EventType::DependencyRemoved, issue_id, Some(depends_on_id.to_string()));
            ctx.mark_dirty(issue_id);
            ctx.invalidate_cache();
            Ok(())
        })
    }

    pub fn dependency_exists_between(&mut self, a: &str, b: &str) -> Result<bool> {
        let rows = self.client.query(
            "SELECT 1 FROM dependencies WHERE (issue_id = $1 AND depends_on_id = $2) OR (issue_id = $2 AND depends_on_id = $1) LIMIT 1",
            &[&a, &b],
        )?;
        Ok(!rows.is_empty())
    }

    pub fn would_create_cycle(&mut self, issue_id: &str, depends_on_id: &str, blocking_only: bool) -> Result<bool> {
        Self::check_cycle(&mut self.client, issue_id, depends_on_id, blocking_only)
    }

    fn check_cycle(client: &mut postgres::Client, issue_id: &str, depends_on_id: &str, blocking_only: bool) -> Result<bool> {
        if issue_id == depends_on_id {
            return Ok(true);
        }
        let type_filter = if blocking_only {
            "AND d.type IN ('blocks', 'parent-child', 'conditional-blocks', 'waits-for')"
        } else {
            ""
        };
        let sql = format!(
            "WITH RECURSIVE chain(id) AS (
                SELECT depends_on_id FROM dependencies d WHERE d.issue_id = $1 {type_filter}
                UNION
                SELECT d.depends_on_id FROM dependencies d JOIN chain ON d.issue_id = chain.id {type_filter}
            )
            SELECT 1 FROM chain WHERE id = $2 LIMIT 1"
        );
        let rows = client.query(&sql, &[&depends_on_id, &issue_id])?;
        Ok(!rows.is_empty())
    }

    pub fn detect_all_cycles(&mut self) -> Result<Vec<Vec<String>>> {
        // Simple: use check_cycle for each dependency pair
        let rows = self.client.query("SELECT issue_id, depends_on_id FROM dependencies", &[])?;
        let mut cycles = Vec::new();
        for row in &rows {
            let issue_id: String = row.get(0);
            let depends_on_id: String = row.get(1);
            if Self::check_cycle(&mut self.client, &issue_id, &depends_on_id, false)? {
                cycles.push(vec![issue_id, depends_on_id]);
            }
        }
        Ok(cycles)
    }

    // -----------------------------------------------------------------------
    // Comments
    // -----------------------------------------------------------------------

    pub fn get_comments(&mut self, issue_id: &str) -> Result<Vec<Comment>> {
        let rows = self.client.query(
            "SELECT id, issue_id, author, text, created_at FROM comments WHERE issue_id = $1 ORDER BY created_at ASC",
            &[&issue_id],
        )?;
        Ok(rows.iter().map(|r| Comment {
            id: r.get::<_, i64>(0),
            issue_id: r.get::<_, String>(1),
            author: r.get::<_, String>(2),
            body: r.get::<_, String>(3),
            created_at: r.get::<_, DateTime<Utc>>(4),
        }).collect())
    }

    pub fn add_comment(&mut self, issue_id: &str, author: &str, text: &str, actor: &str) -> Result<Comment> {
        let now = Utc::now();
        let mut comment_id: i64 = 0;

        self.mutate("add_comment", actor, |tx, ctx| {
            let row = tx.query_one(
                "INSERT INTO comments (issue_id, author, text, created_at) VALUES ($1, $2, $3, $4) RETURNING id",
                &[&issue_id, &author, &text, &now],
            )?;
            comment_id = row.get(0);
            ctx.record_event(EventType::Commented, issue_id, Some(text.to_string()));
            ctx.mark_dirty(issue_id);
            Ok(())
        })?;

        Ok(Comment {
            id: comment_id,
            issue_id: issue_id.to_string(),
            author: author.to_string(),
            body: text.to_string(),
            created_at: now,
        })
    }

    // -----------------------------------------------------------------------
    // Events
    // -----------------------------------------------------------------------

    pub fn get_events(&mut self, issue_id: &str, limit: usize) -> Result<Vec<Event>> {
        events::get_events(&mut self.client, issue_id, limit)
    }

    pub fn get_all_events(&mut self, limit: usize) -> Result<Vec<Event>> {
        events::get_all_events(&mut self.client, limit)
    }

    pub fn count_events(&mut self, issue_id: &str) -> Result<i64> {
        events::count_events(&mut self.client, issue_id)
    }

    // -----------------------------------------------------------------------
    // Config / metadata
    // -----------------------------------------------------------------------

    pub fn get_config(&mut self, key: &str) -> Result<Option<String>> {
        let rows = self.client.query("SELECT value FROM config WHERE key = $1", &[&key])?;
        Ok(rows.first().map(|r| r.get::<_, String>(0)))
    }

    pub fn set_config(&mut self, key: &str, value: &str) -> Result<()> {
        self.client.execute(
            "INSERT INTO config (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value = $2",
            &[&key, &value],
        )?;
        Ok(())
    }

    pub fn delete_config(&mut self, key: &str) -> Result<()> {
        self.client.execute("DELETE FROM config WHERE key = $1", &[&key])?;
        Ok(())
    }

    pub fn get_all_config(&mut self) -> Result<HashMap<String, String>> {
        let rows = self.client.query("SELECT key, value FROM config", &[])?;
        Ok(rows.iter().map(|r| (r.get::<_, String>(0), r.get::<_, String>(1))).collect())
    }

    pub fn get_metadata(&mut self, key: &str) -> Result<Option<String>> {
        let rows = self.client.query("SELECT value FROM metadata WHERE key = $1", &[&key])?;
        Ok(rows.first().map(|r| r.get::<_, String>(0)))
    }

    pub fn set_metadata(&mut self, key: &str, value: &str) -> Result<()> {
        self.client.execute(
            "INSERT INTO metadata (key, value) VALUES ($1, $2) ON CONFLICT (key) DO UPDATE SET value = $2",
            &[&key, &value],
        )?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Dirty tracking / export support
    // -----------------------------------------------------------------------

    pub fn get_dirty_issues(&mut self) -> Result<Vec<String>> {
        let rows = self.client.query("SELECT issue_id FROM dirty_issues", &[])?;
        Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
    }

    pub fn get_dirty_issue_count(&mut self) -> Result<usize> {
        let row = self.client.query_one("SELECT count(*) FROM dirty_issues", &[])?;
        let count: i64 = row.get(0);
        Ok(count as usize)
    }

    pub fn get_issues_needing_export(&mut self, issue_ids: &[String]) -> Result<Vec<String>> {
        if issue_ids.is_empty() {
            return Ok(Vec::new());
        }
        let mut needs_export = Vec::new();
        for chunk in issue_ids.chunks(5000) {
            let mut qb = QueryBuilder::new(
                "SELECT i.id FROM issues i LEFT JOIN export_hashes e ON i.id = e.issue_id WHERE i.id IN ("
            );
            for (idx, id) in chunk.iter().enumerate() {
                if idx > 0 { qb.push_str(", "); }
                let p = qb.push(id.clone());
                qb.push_str(&p);
            }
            qb.push_str(") AND (e.content_hash IS NULL OR e.content_hash != i.content_hash)");
            let rows = self.client.query(&qb.sql, &qb.refs())?;
            for row in &rows {
                needs_export.push(row.get::<_, String>(0));
            }
        }
        Ok(needs_export)
    }

    pub fn update_export_hash(&mut self, issue_id: &str, content_hash: &str) -> Result<()> {
        let now = Utc::now();
        self.client.execute(
            "INSERT INTO export_hashes (issue_id, content_hash, exported_at) VALUES ($1, $2, $3)
             ON CONFLICT (issue_id) DO UPDATE SET content_hash = $2, exported_at = $3",
            &[&issue_id, &content_hash, &now],
        )?;
        Ok(())
    }

    pub fn clear_dirty_flags(&mut self, issue_ids: &[String]) -> Result<()> {
        for chunk in issue_ids.chunks(5000) {
            let mut qb = QueryBuilder::new("DELETE FROM dirty_issues WHERE issue_id IN (");
            for (i, id) in chunk.iter().enumerate() {
                if i > 0 { qb.push_str(", "); }
                let p = qb.push(id.clone());
                qb.push_str(&p);
            }
            qb.push_str(")");
            self.client.execute(&qb.sql, &qb.refs())?;
        }
        Ok(())
    }

    pub fn clear_all_dirty_flags(&mut self) -> Result<()> {
        self.client.execute("DELETE FROM dirty_issues", &[])?;
        Ok(())
    }

    pub fn count_exportable_issues(&mut self) -> Result<usize> {
        let row = self.client.query_one(
            "SELECT count(*) FROM issues WHERE (ephemeral = FALSE OR ephemeral IS NULL) AND id NOT LIKE '%-wisp-%'",
            &[],
        )?;
        let count: i64 = row.get(0);
        Ok(count as usize)
    }

    // -----------------------------------------------------------------------
    // ID operations
    // -----------------------------------------------------------------------

    pub fn id_exists(&mut self, id: &str) -> Result<bool> {
        let rows = self.client.query("SELECT 1 FROM issues WHERE id = $1 LIMIT 1", &[&id])?;
        Ok(!rows.is_empty())
    }

    pub fn resolve_prefix(&mut self, prefix: &str) -> Result<Vec<String>> {
        let pattern = format!("{prefix}%");
        let rows = self.client.query(
            "SELECT id FROM issues WHERE id LIKE $1 ORDER BY id LIMIT 20",
            &[&pattern],
        )?;
        Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
    }

    pub fn is_tombstone(&mut self, id: &str) -> Result<bool> {
        let rows = self.client.query(
            "SELECT 1 FROM issues WHERE id = $1 AND status = 'tombstone' LIMIT 1",
            &[&id],
        )?;
        Ok(!rows.is_empty())
    }

    // -----------------------------------------------------------------------
    // Import / export helpers
    // -----------------------------------------------------------------------

    pub fn upsert_issue_for_import(&mut self, issue: &Issue, actor: &str) -> Result<()> {
        // Check if issue exists
        if self.id_exists(&issue.id)? {
            // Update existing
            let updates = IssueUpdate {
                title: Some(issue.title.clone()),
                description: Some(issue.description.clone()),
                design: Some(issue.design.clone()),
                acceptance_criteria: Some(issue.acceptance_criteria.clone()),
                notes: Some(issue.notes.clone()),
                status: Some(issue.status.clone()),
                priority: Some(issue.priority),
                issue_type: Some(issue.issue_type.clone()),
                assignee: Some(issue.assignee.clone()),
                owner: Some(issue.owner.clone()),
                estimated_minutes: Some(issue.estimated_minutes),
                due_at: Some(issue.due_at),
                defer_until: Some(issue.defer_until),
                external_ref: Some(issue.external_ref.clone()),
                closed_at: Some(issue.closed_at),
                close_reason: Some(issue.close_reason.clone()),
                closed_by_session: Some(issue.closed_by_session.clone()),
                deleted_at: Some(issue.deleted_at),
                deleted_by: Some(issue.deleted_by.clone()),
                delete_reason: Some(issue.delete_reason.clone()),
                skip_cache_rebuild: true,
                ..Default::default()
            };
            self.update_issue(&issue.id, &updates, actor)?;
        } else {
            self.create_issue(issue, actor)?;
        }
        Ok(())
    }

    pub fn sync_labels_for_import(&mut self, issue_id: &str, labels: &[String]) -> Result<()> {
        let current = self.get_labels(issue_id)?;
        let target: HashSet<&str> = labels.iter().map(String::as_str).collect();
        let existing: HashSet<&str> = current.iter().map(String::as_str).collect();

        for label in &target {
            if !existing.contains(label) {
                self.client.execute(
                    "INSERT INTO labels (issue_id, label) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                    &[&issue_id, label],
                )?;
            }
        }
        for label in &existing {
            if !target.contains(label) {
                self.client.execute(
                    "DELETE FROM labels WHERE issue_id = $1 AND label = $2",
                    &[&issue_id, label],
                )?;
            }
        }
        Ok(())
    }

    pub fn sync_dependencies_for_import(&mut self, issue_id: &str, deps: &[Dependency]) -> Result<()> {
        // Remove existing and re-add
        self.client.execute("DELETE FROM dependencies WHERE issue_id = $1", &[&issue_id])?;
        for dep in deps {
            self.client.execute(
                "INSERT INTO dependencies (issue_id, depends_on_id, type, created_at, created_by, metadata, thread_id)
                 VALUES ($1, $2, $3, $4, $5, $6, $7) ON CONFLICT DO NOTHING",
                &[
                    &dep.issue_id, &dep.depends_on_id, &dep.dep_type.as_str(),
                    &dep.created_at, &dep.created_by as &(dyn ToSql + Sync),
                    &dep.metadata as &(dyn ToSql + Sync),
                    &dep.thread_id as &(dyn ToSql + Sync),
                ],
            )?;
        }
        Ok(())
    }

    pub fn sync_comments_for_import(&mut self, issue_id: &str, comments: &[Comment]) -> Result<()> {
        self.client.execute("DELETE FROM comments WHERE issue_id = $1", &[&issue_id])?;
        for comment in comments {
            self.client.execute(
                "INSERT INTO comments (issue_id, author, text, created_at) VALUES ($1, $2, $3, $4)",
                &[&issue_id, &comment.author, &comment.body, &comment.created_at],
            )?;
        }
        Ok(())
    }

    pub fn get_issue_for_export(&mut self, id: &str) -> Result<Option<Issue>> {
        let mut issue = match self.get_issue(id)? {
            Some(i) => i,
            None => return Ok(None),
        };
        issue.labels = self.get_labels(id)?;
        issue.dependencies = self.get_dependencies(id)?;
        issue.comments = self.get_comments(id)?;
        Ok(Some(issue))
    }

    pub fn get_dependencies_full(&mut self, issue_id: &str) -> Result<Vec<Dependency>> {
        self.get_dependencies(issue_id)
    }

    pub fn find_by_external_ref(&mut self, external_ref: &str) -> Result<Option<Issue>> {
        let rows = self.client.query(
            &format!("SELECT {ISSUE_COLS} FROM issues WHERE external_ref = $1"),
            &[&external_ref],
        )?;
        match rows.first() {
            Some(row) => Ok(Some(Self::issue_from_row(row)?)),
            None => Ok(None),
        }
    }

    pub fn find_by_content_hash(&mut self, hash: &str) -> Result<Option<Issue>> {
        let rows = self.client.query(
            &format!("SELECT {ISSUE_COLS} FROM issues WHERE content_hash = $1"),
            &[&hash],
        )?;
        match rows.first() {
            Some(row) => Ok(Some(Self::issue_from_row(row)?)),
            None => Ok(None),
        }
    }

    // -----------------------------------------------------------------------
    // Parent / child helpers
    // -----------------------------------------------------------------------

    pub fn get_parent_id(&mut self, issue_id: &str) -> Result<Option<String>> {
        let rows = self.client.query(
            "SELECT depends_on_id FROM dependencies WHERE issue_id = $1 AND type = 'parent-child' LIMIT 1",
            &[&issue_id],
        )?;
        Ok(rows.first().map(|r| r.get::<_, String>(0)))
    }

    pub fn next_child_number(&mut self, parent_id: &str) -> Result<i32> {
        let row = self.client.query_one(
            "INSERT INTO child_counters (parent_id, last_child) VALUES ($1, 1)
             ON CONFLICT (parent_id) DO UPDATE SET last_child = child_counters.last_child + 1
             RETURNING last_child",
            &[&parent_id],
        )?;
        Ok(row.get::<_, i32>(0))
    }

    pub fn collect_descendant_ids(&mut self, parent_id: &str) -> Result<Vec<String>> {
        let rows = self.client.query(
            "WITH RECURSIVE descendants(id) AS (
                SELECT issue_id FROM dependencies WHERE depends_on_id = $1 AND type = 'parent-child'
                UNION
                SELECT d.issue_id FROM dependencies d
                JOIN descendants ON d.depends_on_id = descendants.id
                WHERE d.type = 'parent-child'
            )
            SELECT id FROM descendants",
            &[&parent_id],
        )?;
        Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
    }

    // -----------------------------------------------------------------------
    // Issue details (composite read)
    // -----------------------------------------------------------------------

    pub fn get_issue_details(&mut self, id: &str) -> Result<Option<crate::format::IssueDetails>> {
        let issue = match self.get_issue(id)? {
            Some(i) => i,
            None => return Ok(None),
        };

        let labels = self.get_labels(id)?;
        let dep_details = self.get_dependencies_with_metadata(id)?;
        let dependents = self.get_dependents_with_metadata(id)?;
        let comments = self.get_comments(id)?;
        let events = self.get_events(id, 50)?;
        let parent_id = self.get_parent_id(id)?;

        Ok(Some(crate::format::IssueDetails {
            issue,
            labels,
            dependencies: dep_details,
            dependents,
            comments,
            events,
            parent: parent_id,
        }))
    }

    pub fn get_dependencies_with_metadata(&mut self, issue_id: &str) -> Result<Vec<crate::format::IssueWithDependencyMetadata>> {
        let deps = self.get_dependencies(issue_id)?;
        let mut result = Vec::new();
        for dep in deps {
            let target = self.get_issue(&dep.depends_on_id)?;
            if let Some(target) = target {
                result.push(crate::format::IssueWithDependencyMetadata {
                    id: target.id.clone(),
                    title: target.title.clone(),
                    status: target.status.clone(),
                    priority: target.priority,
                    dep_type: dep.dep_type.as_str().to_string(),
                });
            }
        }
        Ok(result)
    }

    pub fn get_dependents_with_metadata(&mut self, issue_id: &str) -> Result<Vec<crate::format::IssueWithDependencyMetadata>> {
        let deps = self.get_dependents(issue_id)?;
        let mut result = Vec::new();
        for dep in deps {
            let target = self.get_issue(&dep.issue_id)?;
            if let Some(target) = target {
                result.push(crate::format::IssueWithDependencyMetadata {
                    id: target.id.clone(),
                    title: target.title.clone(),
                    status: target.status.clone(),
                    priority: target.priority,
                    dep_type: dep.dep_type.as_str().to_string(),
                });
            }
        }
        Ok(result)
    }

    // -----------------------------------------------------------------------
    // Bulk read methods
    // -----------------------------------------------------------------------

    pub fn get_all_ids(&mut self) -> Result<Vec<String>> {
        let rows = self.client.query("SELECT id FROM issues ORDER BY id", &[])?;
        Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
    }

    pub fn count_issues(&mut self) -> Result<usize> {
        let row = self.client.query_one("SELECT count(*) FROM issues", &[])?;
        let count: i64 = row.get(0);
        Ok(count as usize)
    }

    pub fn get_all_issues_for_export(&mut self) -> Result<Vec<Issue>> {
        let rows = self.client.query(
            &format!(
                "SELECT {ISSUE_COLS} FROM issues
                 WHERE (ephemeral = FALSE OR ephemeral IS NULL)
                   AND id NOT LIKE '%-wisp-%'
                 ORDER BY id"
            ),
            &[],
        )?;
        rows.iter().map(Self::issue_from_row).collect()
    }

    pub fn get_all_dependency_records(&mut self) -> Result<HashMap<String, Vec<Dependency>>> {
        let rows = self.client.query(
            "SELECT issue_id, depends_on_id, type, created_at, created_by, metadata, thread_id
             FROM dependencies ORDER BY issue_id, depends_on_id",
            &[],
        )?;
        let mut map: HashMap<String, Vec<Dependency>> = HashMap::new();
        for row in &rows {
            let dep = Self::dep_from_row(row);
            map.entry(dep.issue_id.clone()).or_default().push(dep);
        }
        Ok(map)
    }

    pub fn get_all_labels(&mut self) -> Result<HashMap<String, Vec<String>>> {
        let rows = self.client.query(
            "SELECT issue_id, label FROM labels ORDER BY issue_id, label",
            &[],
        )?;
        let mut map: HashMap<String, Vec<String>> = HashMap::new();
        for row in &rows {
            let issue_id: String = row.get(0);
            let label: String = row.get(1);
            map.entry(issue_id).or_default().push(label);
        }
        Ok(map)
    }

    pub fn get_all_comments(&mut self) -> Result<HashMap<String, Vec<Comment>>> {
        let rows = self.client.query(
            "SELECT id, issue_id, author, text, created_at
             FROM comments ORDER BY issue_id, created_at ASC",
            &[],
        )?;
        let mut map: HashMap<String, Vec<Comment>> = HashMap::new();
        for row in &rows {
            let comment = Comment {
                id: row.get::<_, i64>(0),
                issue_id: row.get::<_, String>(1),
                author: row.get::<_, String>(2),
                body: row.get::<_, String>(3),
                created_at: row.get::<_, DateTime<Utc>>(4),
            };
            map.entry(comment.issue_id.clone()).or_default().push(comment);
        }
        Ok(map)
    }

    pub fn get_labels_for_issues(
        &mut self,
        issue_ids: &[String],
    ) -> Result<HashMap<String, Vec<String>>> {
        let mut map: HashMap<String, Vec<String>> = HashMap::new();
        if issue_ids.is_empty() {
            return Ok(map);
        }
        for chunk in issue_ids.chunks(5000) {
            let mut qb = QueryBuilder::new("SELECT issue_id, label FROM labels WHERE issue_id IN (");
            for (i, id) in chunk.iter().enumerate() {
                if i > 0 { qb.push_str(", "); }
                let p = qb.push(id.clone());
                qb.push_str(&p);
            }
            qb.push_str(") ORDER BY issue_id, label");
            let rows = self.client.query(&qb.sql, &qb.refs())?;
            for row in &rows {
                let issue_id: String = row.get(0);
                let label: String = row.get(1);
                map.entry(issue_id).or_default().push(label);
            }
        }
        Ok(map)
    }

    pub fn get_unique_labels_with_counts(&mut self) -> Result<Vec<(String, i64)>> {
        let rows = self.client.query(
            r"SELECT l.label, COUNT(*) as count
              FROM labels l
              JOIN issues i ON l.issue_id = i.id
              WHERE i.status != 'tombstone'
              GROUP BY l.label
              ORDER BY l.label",
            &[],
        )?;
        Ok(rows.iter().map(|r| (r.get::<_, String>(0), r.get::<_, i64>(1))).collect())
    }

    pub fn count_dependencies_for_issues(
        &mut self,
        issue_ids: &[String],
    ) -> Result<HashMap<String, usize>> {
        let mut map = HashMap::new();
        if issue_ids.is_empty() {
            return Ok(map);
        }
        for chunk in issue_ids.chunks(5000) {
            let mut qb = QueryBuilder::new(
                "SELECT issue_id, COUNT(*) FROM dependencies WHERE issue_id IN ("
            );
            for (i, id) in chunk.iter().enumerate() {
                if i > 0 { qb.push_str(", "); }
                let p = qb.push(id.clone());
                qb.push_str(&p);
            }
            qb.push_str(") GROUP BY issue_id");
            let rows = self.client.query(&qb.sql, &qb.refs())?;
            for row in &rows {
                let issue_id: String = row.get(0);
                let count: i64 = row.get(1);
                map.insert(issue_id, count as usize);
            }
        }
        Ok(map)
    }

    pub fn count_dependents_for_issues(
        &mut self,
        issue_ids: &[String],
    ) -> Result<HashMap<String, usize>> {
        let mut map = HashMap::new();
        if issue_ids.is_empty() {
            return Ok(map);
        }
        for chunk in issue_ids.chunks(5000) {
            let mut qb = QueryBuilder::new(
                "SELECT depends_on_id, COUNT(*) FROM dependencies WHERE depends_on_id IN ("
            );
            for (i, id) in chunk.iter().enumerate() {
                if i > 0 { qb.push_str(", "); }
                let p = qb.push(id.clone());
                qb.push_str(&p);
            }
            qb.push_str(") GROUP BY depends_on_id");
            let rows = self.client.query(&qb.sql, &qb.refs())?;
            for row in &rows {
                let depends_on_id: String = row.get(0);
                let count: i64 = row.get(1);
                map.insert(depends_on_id, count as usize);
            }
        }
        Ok(map)
    }

    pub fn find_ids_by_hash(&mut self, hash_suffix: &str) -> Result<Vec<String>> {
        let escaped = escape_like_pattern(hash_suffix);
        let pattern = format!("%-{escaped}%");
        let rows = self.client.query(
            "SELECT id FROM issues WHERE id LIKE $1 ESCAPE '\\' ORDER BY id",
            &[&pattern],
        )?;
        Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
    }

    pub fn get_blocked_issues(&mut self) -> Result<Vec<(Issue, Vec<String>)>> {
        let rows = self.client.query(
            &format!(
                "SELECT {ISSUE_COLS}, c.blocked_by
                 FROM issues
                 JOIN blocked_issues_cache c ON issues.id = c.issue_id
                 WHERE issues.status IN ('open', 'in_progress')
                 ORDER BY issues.priority ASC, issues.created_at DESC"
            ),
            &[],
        )?;
        let mut results = Vec::new();
        for row in &rows {
            let issue = Self::issue_from_row(&row)?;
            let blocked_by_json: String = row.get(36);
            let blockers: Vec<String> = serde_json::from_str(&blocked_by_json).unwrap_or_default();
            results.push((issue, blockers));
        }
        Ok(results)
    }

    pub fn resolve_external_dependency_statuses(
        &mut self,
        _external_db_paths: &HashMap<String, PathBuf>,
        _blocking_only: bool,
    ) -> Result<HashMap<String, bool>> {
        // External project support requires opening other PG databases.
        // For now, return empty map (no external deps resolved).
        Ok(HashMap::new())
    }

    pub fn external_blockers(
        &mut self,
        _external_statuses: &HashMap<String, bool>,
    ) -> Result<HashMap<String, Vec<String>>> {
        // External blocker support stub - return empty map.
        Ok(HashMap::new())
    }

    // -----------------------------------------------------------------------
    // Additional mutation methods
    // -----------------------------------------------------------------------

    pub fn remove_parent(&mut self, issue_id: &str, actor: &str) -> Result<bool> {
        self.mutate("remove_parent", actor, |tx, ctx| {
            let count = tx.execute(
                "DELETE FROM dependencies WHERE issue_id = $1 AND type = 'parent-child'",
                &[&issue_id],
            )?;
            if count > 0 {
                ctx.record_event(EventType::DependencyRemoved, issue_id, Some("Removed parent".to_string()));
                ctx.mark_dirty(issue_id);
                ctx.invalidate_cache();
            }
            Ok(count > 0)
        })
    }

    pub fn remove_all_dependencies(&mut self, issue_id: &str, actor: &str) -> Result<usize> {
        self.mutate("remove_all_dependencies", actor, |tx, ctx| {
            // Get affected issue IDs first
            let dep_rows = tx.query(
                "SELECT DISTINCT issue_id FROM dependencies WHERE depends_on_id = $1
                 UNION SELECT DISTINCT depends_on_id FROM dependencies WHERE issue_id = $1",
                &[&issue_id],
            )?;
            let affected: Vec<String> = dep_rows.iter().map(|r| r.get::<_, String>(0)).collect();

            let count1 = tx.execute("DELETE FROM dependencies WHERE issue_id = $1", &[&issue_id])?;
            let count2 = tx.execute("DELETE FROM dependencies WHERE depends_on_id = $1", &[&issue_id])?;

            ctx.record_event(EventType::DependencyRemoved, issue_id, Some("Removed all dependencies".to_string()));
            ctx.mark_dirty(issue_id);
            for aid in &affected {
                ctx.mark_dirty(aid);
            }
            ctx.invalidate_cache();
            Ok((count1 + count2) as usize)
        })
    }

    pub fn set_labels(&mut self, issue_id: &str, labels: &[String], actor: &str) -> Result<()> {
        self.mutate("set_labels", actor, |tx, ctx| {
            // Get old labels
            let old_rows = tx.query(
                "SELECT label FROM labels WHERE issue_id = $1",
                &[&issue_id],
            )?;
            let old_labels: HashSet<String> = old_rows.iter().map(|r| r.get::<_, String>(0)).collect();
            let new_labels: HashSet<String> = labels.iter().cloned().collect();

            // Remove old labels
            for label in &old_labels {
                if !new_labels.contains(label) {
                    tx.execute(
                        "DELETE FROM labels WHERE issue_id = $1 AND label = $2",
                        &[&issue_id, label],
                    )?;
                    ctx.record_event(EventType::LabelRemoved, issue_id, Some(label.clone()));
                }
            }

            // Add new labels
            for label in &new_labels {
                if !old_labels.contains(label) {
                    tx.execute(
                        "INSERT INTO labels (issue_id, label) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                        &[&issue_id, label],
                    )?;
                    ctx.record_event(EventType::LabelAdded, issue_id, Some(label.clone()));
                }
            }

            ctx.mark_dirty(issue_id);
            Ok(())
        })
    }

    pub fn rename_label(&mut self, old_name: &str, new_name: &str, actor: &str) -> Result<usize> {
        self.mutate("rename_label", actor, |tx, ctx| {
            let id_rows = tx.query(
                "SELECT issue_id FROM labels WHERE label = $1",
                &[&old_name],
            )?;
            let affected_ids: Vec<String> = id_rows.iter().map(|r| r.get::<_, String>(0)).collect();

            // Delete where new label already exists (avoid duplicate)
            tx.execute(
                "DELETE FROM labels WHERE label = $1 AND issue_id IN (SELECT issue_id FROM labels WHERE label = $2)",
                &[&old_name, &new_name],
            )?;

            // Rename remaining
            let count = tx.execute(
                "UPDATE labels SET label = $2 WHERE label = $1",
                &[&old_name, &new_name],
            )?;

            for aid in &affected_ids {
                ctx.record_event(EventType::LabelRemoved, aid, Some(old_name.to_string()));
                ctx.record_event(EventType::LabelAdded, aid, Some(new_name.to_string()));
                ctx.mark_dirty(aid);
            }

            Ok(count as usize)
        })
    }

    // -----------------------------------------------------------------------
    // Dirty tracking / export additional methods
    // -----------------------------------------------------------------------

    pub fn get_dirty_issue_ids(&mut self) -> Result<Vec<String>> {
        let rows = self.client.query(
            "SELECT issue_id FROM dirty_issues ORDER BY marked_at",
            &[],
        )?;
        Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
    }

    pub fn clear_dirty_issues(&mut self, issue_ids: &[String]) -> Result<usize> {
        if issue_ids.is_empty() {
            return Ok(0);
        }
        let mut total = 0u64;
        for chunk in issue_ids.chunks(5000) {
            let mut qb = QueryBuilder::new("DELETE FROM dirty_issues WHERE issue_id IN (");
            for (i, id) in chunk.iter().enumerate() {
                if i > 0 { qb.push_str(", "); }
                let p = qb.push(id.clone());
                qb.push_str(&p);
            }
            qb.push_str(")");
            total += self.client.execute(&qb.sql, &qb.refs())?;
        }
        Ok(total as usize)
    }

    pub fn set_export_hashes(&mut self, exports: &[(String, String)]) -> Result<usize> {
        if exports.is_empty() {
            return Ok(0);
        }
        let now = Utc::now();
        let mut count: u64 = 0;
        for (issue_id, content_hash) in exports {
            count += self.client.execute(
                "INSERT INTO export_hashes (issue_id, content_hash, exported_at) VALUES ($1, $2, $3)
                 ON CONFLICT (issue_id) DO UPDATE SET content_hash = $2, exported_at = $3",
                &[issue_id, content_hash, &now],
            )?;
        }
        Ok(count as usize)
    }

    pub fn clear_all_export_hashes(&mut self) -> Result<usize> {
        let count = self.client.execute("DELETE FROM export_hashes", &[])?;
        Ok(count as usize)
    }

    // -----------------------------------------------------------------------
    // Private helpers
    // -----------------------------------------------------------------------

    fn issue_from_row(row: &postgres::Row) -> Result<Issue> {
        let status_str: String = row.get(7);
        let priority_val: i32 = row.get(8);
        let issue_type_str: String = row.get(9);

        Ok(Issue {
            id: row.get::<_, String>(0),
            content_hash: row.get::<_, Option<String>>(1),
            title: row.get::<_, String>(2),
            description: empty_to_none(&row.get::<_, String>(3)),
            design: empty_to_none(&row.get::<_, String>(4)),
            acceptance_criteria: empty_to_none(&row.get::<_, String>(5)),
            notes: empty_to_none(&row.get::<_, String>(6)),
            status: status_str.parse::<Status>().unwrap_or(Status::Open),
            priority: Priority(priority_val),
            issue_type: issue_type_str.parse::<IssueType>().unwrap_or(IssueType::Task),
            assignee: row.get::<_, Option<String>>(10),
            owner: empty_to_none(&row.get::<_, String>(11)),
            estimated_minutes: row.get::<_, Option<i32>>(12),
            created_at: row.get::<_, DateTime<Utc>>(13),
            created_by: empty_to_none(&row.get::<_, String>(14)),
            updated_at: row.get::<_, DateTime<Utc>>(15),
            closed_at: row.get::<_, Option<DateTime<Utc>>>(16),
            close_reason: empty_to_none(&row.get::<_, String>(17)),
            closed_by_session: empty_to_none(&row.get::<_, String>(18)),
            due_at: row.get::<_, Option<DateTime<Utc>>>(19),
            defer_until: row.get::<_, Option<DateTime<Utc>>>(20),
            external_ref: row.get::<_, Option<String>>(21),
            source_system: empty_to_none(&row.get::<_, String>(22)),
            source_repo: empty_to_none(&row.get::<_, String>(23)),
            deleted_at: row.get::<_, Option<DateTime<Utc>>>(24),
            deleted_by: empty_to_none(&row.get::<_, String>(25)),
            delete_reason: empty_to_none(&row.get::<_, String>(26)),
            original_type: empty_to_none(&row.get::<_, String>(27)),
            compaction_level: row.get::<_, Option<i32>>(28),
            compacted_at: row.get::<_, Option<DateTime<Utc>>>(29),
            compacted_at_commit: empty_to_none(&row.get::<_, String>(30)),
            original_size: row.get::<_, Option<i32>>(31),
            sender: empty_to_none(&row.get::<_, String>(32)),
            ephemeral: row.get::<_, bool>(33),
            pinned: row.get::<_, bool>(34),
            is_template: row.get::<_, bool>(35),
            labels: vec![],
            dependencies: vec![],
            comments: vec![],
        })
    }

    fn dep_from_row(row: &postgres::Row) -> Dependency {
        Dependency {
            issue_id: row.get::<_, String>(0),
            depends_on_id: row.get::<_, String>(1),
            dep_type: row.get::<_, String>(2).parse::<DependencyType>().unwrap_or(DependencyType::Related),
            created_at: row.get::<_, DateTime<Utc>>(3),
            created_by: row.get::<_, Option<String>>(4),
            metadata: row.get::<_, Option<String>>(5),
            thread_id: row.get::<_, Option<String>>(6),
        }
    }

    fn apply_list_filters(qb: &mut QueryBuilder, filters: &ListFilters) {
        if let Some(ref statuses) = filters.statuses {
            if !statuses.is_empty() {
                qb.push_str(" AND status IN (");
                for (i, s) in statuses.iter().enumerate() {
                    if i > 0 { qb.push_str(", "); }
                    let p = qb.push(s.as_str().to_string());
                    qb.push_str(&p);
                }
                qb.push_str(")");
            }
        }

        if let Some(ref types) = filters.types {
            if !types.is_empty() {
                qb.push_str(" AND issue_type IN (");
                for (i, t) in types.iter().enumerate() {
                    if i > 0 { qb.push_str(", "); }
                    let p = qb.push(t.as_str().to_string());
                    qb.push_str(&p);
                }
                qb.push_str(")");
            }
        }

        if let Some(ref priorities) = filters.priorities {
            if !priorities.is_empty() {
                qb.push_str(" AND priority IN (");
                for (i, pr) in priorities.iter().enumerate() {
                    if i > 0 { qb.push_str(", "); }
                    let p = qb.push(pr.0);
                    qb.push_str(&p);
                }
                qb.push_str(")");
            }
        }

        if let Some(ref assignee) = filters.assignee {
            let p = qb.push(assignee.clone());
            let _ = write!(qb.sql, " AND assignee = {p}");
        }

        if filters.unassigned {
            qb.push_str(" AND assignee IS NULL");
        }

        if !filters.include_closed {
            if filters.include_deferred {
                qb.push_str(" AND status NOT IN ('closed', 'tombstone')");
            } else {
                qb.push_str(" AND status NOT IN ('closed', 'tombstone', 'deferred')");
            }
        }

        if !filters.include_templates {
            qb.push_str(" AND (is_template = FALSE OR is_template IS NULL)");
        }

        if let Some(ref labels) = filters.labels {
            for label in labels {
                let p = qb.push(label.clone());
                let _ = write!(qb.sql, " AND id IN (SELECT issue_id FROM labels WHERE label = {p})");
            }
        }

        if let Some(ref labels_or) = filters.labels_or {
            if !labels_or.is_empty() {
                qb.push_str(" AND id IN (SELECT issue_id FROM labels WHERE label IN (");
                for (i, l) in labels_or.iter().enumerate() {
                    if i > 0 { qb.push_str(", "); }
                    let p = qb.push(l.clone());
                    qb.push_str(&p);
                }
                qb.push_str("))");
            }
        }

        if let Some(ref title_contains) = filters.title_contains {
            let escaped = escape_like_pattern(title_contains);
            let p = qb.push(format!("%{escaped}%"));
            let _ = write!(qb.sql, " AND title LIKE {p} ESCAPE '\\'");
        }

        if let Some(ts) = filters.updated_before {
            let p = qb.push(ts);
            let _ = write!(qb.sql, " AND updated_at <= {p}");
        }
        if let Some(ts) = filters.updated_after {
            let p = qb.push(ts);
            let _ = write!(qb.sql, " AND updated_at >= {p}");
        }
    }
}

/// Implement the `DependencyStore` trait for `PgStorage`.
impl crate::validation::DependencyStore for PgStorage {
    fn issue_exists(&mut self, id: &str) -> std::result::Result<bool, crate::error::BeadsError> {
        self.id_exists(id)
    }

    fn dependency_exists(
        &mut self,
        issue_id: &str,
        depends_on_id: &str,
    ) -> std::result::Result<bool, crate::error::BeadsError> {
        self.dependency_exists_between(issue_id, depends_on_id)
    }

    fn would_create_cycle(
        &mut self,
        issue_id: &str,
        depends_on_id: &str,
    ) -> std::result::Result<bool, crate::error::BeadsError> {
        self.would_create_cycle(issue_id, depends_on_id, true)
    }
}

/// Query external project capabilities (stub for PG - always returns empty).
pub fn query_external_project_capabilities(
    _db_path: &std::path::Path,
) -> Result<HashSet<String>> {
    Ok(HashSet::new())
}
