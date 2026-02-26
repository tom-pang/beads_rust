//! PostgreSQL storage layer for `beads_rust`.
//!
//! This module provides the persistence layer using PostgreSQL with:
//! - Transaction discipline for atomic writes
//! - Dirty tracking for JSONL export
//! - Blocked cache for ready/blocked queries
//!
//! # Submodules
//!
//! - [`events`] - Audit event storage (insertion, retrieval)
//! - [`schema`] - Database schema definitions
//! - [`postgres`] - Main PostgreSQL storage implementation

pub mod events;
pub mod postgres;
pub mod schema;

pub use postgres::{IssueUpdate, ListFilters, PgStorage, ReadyFilters, ReadySortPolicy};
