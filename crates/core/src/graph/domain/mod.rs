//! Owned domain types for a UUID-addressed graph and its nodes.

pub mod dag;
#[path = "settings/docker.rs"]
pub mod docker;
pub mod node;
pub mod settings;

pub use docker::DockerSettings;
