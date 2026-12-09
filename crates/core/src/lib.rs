//! Shared types and traits for defining Rayflow graphs, tracking node execution,
//! and scheduling jobs on agents.

// Rustdoc passes this crate as `--extern core` when compiling doctests.
// Keep the standard library paths used by derives available under that name.
#[cfg(doctest)]
extern crate std as core;

pub mod errors;
pub mod execution;
pub mod graph;
pub mod pagination;
pub mod poll;
pub mod scheduler;

/// An identifier that can be copied during traversal and used as a lookup key.
pub trait Id: Copy + Eq + std::hash::Hash + std::fmt::Debug + std::fmt::Display {}

impl crate::Id for uuid::Uuid {}
