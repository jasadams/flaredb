//! What an index build holds in memory, counted in the shared memory pool.
//!
//! Every index kind (star-tree, inverted, range) is built under one account.
//! Nothing is set aside for a build: it is charged for each buffer while it has
//! it, under one consumer name per running build.

use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryPool, MemoryReservation, UnboundedMemoryPool,
};

/// Consumer name of a running build's buffers.
pub const BUILD_CONSUMER: &str = "index-build";

/// One build's account with the shared pool.
#[derive(Debug)]
pub struct BuildMemory {
    consumer: MemoryReservation,
    refusable: bool,
}

impl BuildMemory {
    /// For a build that must finish (sealing a segment, `.load`, the background
    /// rebuild): the memory is counted even when the pool is full, so queries
    /// see it and give way, but the build is never refused.
    #[must_use]
    pub fn counted(pool: &Arc<dyn MemoryPool>) -> Self {
        Self::new(pool, false)
    }

    /// For a build someone asked for and can be told no: it fails when the pool
    /// cannot give it what it needs.
    #[must_use]
    pub fn limited(pool: &Arc<dyn MemoryPool>) -> Self {
        Self::new(pool, true)
    }

    /// For a build outside a server, with no pool to count in.
    #[must_use]
    pub fn unbounded() -> Self {
        let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
        Self::new(&pool, false)
    }

    fn new(pool: &Arc<dyn MemoryPool>, refusable: bool) -> Self {
        Self {
            consumer: MemoryConsumer::new(BUILD_CONSUMER).register(pool),
            refusable,
        }
    }

    /// An account for one buffer, empty. Dropping it gives the memory back.
    pub(crate) fn buffer(&self) -> Held {
        Held {
            reservation: self.consumer.new_empty(),
            refusable: self.refusable,
        }
    }
}

/// The bytes counted for one buffer.
#[derive(Debug)]
pub(crate) struct Held {
    reservation: MemoryReservation,
    refusable: bool,
}

impl Held {
    /// Count `bytes` for this buffer. Call before allocating where the size is
    /// known.
    ///
    /// # Errors
    ///
    /// The build may be refused and the pool cannot give `bytes`.
    pub(crate) fn set(&self, bytes: usize) -> Result<()> {
        if self.refusable {
            self.reservation
                .try_resize(bytes)
                .context("not enough memory to build the index")?;
        } else {
            self.reservation.resize(bytes);
        }
        Ok(())
    }
}
