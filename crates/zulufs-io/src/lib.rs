//! Layer 1 aligned DMA buffer pool, CPU core affinity, adaptive hybrid poller, and unified
//! async direct-I/O file drivers (`io_uring` `FixedBuffers` on Linux + bounded-pool `pread`/`pwrite`).

pub mod buffer_pool;
pub mod core_affinity;
pub mod driver;
pub mod poller;
#[cfg(all(target_os = "linux", feature = "linux-uring"))]
pub mod sys_linux_uring;
pub mod sys_portable;

pub use buffer_pool::{
    AlignedBufferPool, BASE_PAGE_BYTES, BufClass, BufferPoolConfig, BufferPoolStats, ChannelQuotas,
    DEFAULT_SUPER_REGION_BYTES, FixedBufDmaGuard, FixedBufMut, FixedBufSlice, HopChannel,
    MIN_IO_ALIGN_BYTES, SUPER_REGION_ALIGN_BYTES,
};
pub use core_affinity::{
    allowed_cores, available_cores, current_worker_id, pin_current_thread,
    pin_worker_thread_best_effort, pinned_core_id,
};
pub use driver::{
    DirectFile, IoDriver, ReadFixedFuture, SyncDataFuture, UringSetupStage, WriteFixedFuture,
    diagnose_uring_error,
};
pub use poller::{
    AdaptiveHybridPoller, DEFAULT_CLOCK_CHECK_STRIDE, DEFAULT_SPIN_BUDGET, PollerConfig,
    PollerStats, PollerWaker,
};
#[cfg(all(target_os = "linux", feature = "linux-uring"))]
pub use sys_linux_uring::{
    LocalUringDriver, LocalUringReactor, UringDriverConfig, UringIoDriver, create_local_uring,
    create_local_uring_diagnosed,
};
pub use sys_portable::{PortableDriverConfig, PortableIoDriver};
