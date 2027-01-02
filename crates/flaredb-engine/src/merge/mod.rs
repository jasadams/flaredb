//! Merging a table's small data files into larger ones
//! (`docs/plans/2027-01-02-file-merging-design.md`).

mod config;
mod control;
mod indexes;
mod plan;
mod rows;
mod run;
mod select;
#[cfg(test)]
mod tests;

pub use config::{DEFAULT_MAX_FILE_BYTES, DEFAULT_MAX_FILE_ROWS, MergeConfig};
pub(crate) use control::{Blocked, MergeControl};
pub(crate) use run::{MergeOutcome, Merger};
