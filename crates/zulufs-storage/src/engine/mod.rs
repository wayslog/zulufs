//! Layer 3 per-drive `ChunkEngine` building blocks:
//! - [`segment`]: lazy `16 GiB` segment containers with `16 MiB` out-of-band `4 KiB` `CRC32C` headers
//! - [`zero_warmer`]: background progressive physical zero-warming (`ProgressiveZeroWarmer`)
//! - [`slot_allocator`]: 3-tier durable allocator + 4-layer anti-fragmentation + `4 KiB` Ephemeral FIFO ring
//! - [`tiny_kv_store`]: isolated write-once `v == 1` `tiny_kv` CF (`<= 64 KiB`)
//! - [`meta_store`]: drive-local `ChunkMetaStore` (`chunk_meta`, `tiny_kv`, `ephemeral_meta`)

pub mod meta_store;
pub mod segment;
pub mod slot_allocator;
pub mod tiny_kv_store;
pub mod zero_warmer;
