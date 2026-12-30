//! M4 `zulufs-client` tests: Close-to-Open aligned `256 KiB` `L1DiskCache`, `Negative Dentry`
//! `>= 90%` `import torch` ENOENT storm reduction, origin-tagged async `CoherenceBus`,
//! `PeerRecorder` attribution, and `#D064` symlink mount-root sandbox.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tempfile::TempDir;
use zulufs_client::{
    FuseInvalidator, L1BlockKey, L1CacheConfig, MutationOrigin, ZulufsClient, ZulufsClientConfig,
    normalize_subpath, validate_symlink_target, with_peer_recorder,
};
use zulufs_common::{HostId, InodeId, TargetId, ZulufsError};
use zulufs_io::{BufferPoolConfig, IoDriver};
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_transport::EndpointAddr;

struct RecordingFuseInvalidator {
    entries: Mutex<Vec<(InodeId, String)>>,
    inodes: Mutex<Vec<(InodeId, i64, i64)>>,
}

impl RecordingFuseInvalidator {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            entries: Mutex::new(Vec::new()),
            inodes: Mutex::new(Vec::new()),
        })
    }

    fn clear(&self) {
        self.entries.lock().clear();
        self.inodes.lock().clear();
    }
}

impl FuseInvalidator for RecordingFuseInvalidator {
    fn invalidate_entry(
        &self,
        parent: InodeId,
        name: String,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            self.entries.lock().push((parent, name));
        })
    }

    fn invalidate_inode(
        &self,
        inode: InodeId,
        offset: i64,
        len: i64,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(async move {
            self.inodes.lock().push((inode, offset, len));
        })
    }
}

struct MiniCluster {
    _tmp: TempDir,
    meta: Arc<MetaServer<MemoryEngine>>,
    storage_srv: Arc<StorageRpcServer<MemoryEngine>>,
    storage_ep: EndpointAddr,
}

impl MiniCluster {
    async fn start() -> Self {
        let tmp = TempDir::new().expect("tmp");
        let kv = Arc::new(MemoryEngine::new());
        let mcfg = MetaServerConfig {
            placement: PlacementConfig {
                replication_factor: 1,
                target_grace_ms: 60_000,
                ..PlacementConfig::default()
            },
            ..Default::default()
        };
        let meta = MetaServer::start(mcfg, kv).await.expect("meta start");
        let mut members = BTreeMap::new();
        members.insert(1, meta.endpoint().clone());
        meta.initialize_cluster(members).await.expect("init meta");
        for _ in 0..80 {
            if meta.placement().is_leader() && meta.namespace().is_leader() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        meta.namespace().bootstrap_root().await.expect("root");

        let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("storage_t1"));
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 2;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let skv = Arc::new(MemoryEngine::new());
        let driver = IoDriver::with_default_portable().expect("driver");
        let target = Arc::new(
            StorageTarget::open_with_kv(tcfg, skv, driver)
                .await
                .expect("open target"),
        );
        let scfg = StorageRpcServerConfig {
            target_id: TargetId(1),
            host_id: HostId(1),
            bind_addr: "127.0.0.1:0".into(),
            meta_endpoints: vec![meta.endpoint().clone()],
            boot_instance_id: 1,
            heartbeat_interval: Duration::from_millis(250),
        };
        let storage_srv = StorageRpcServer::start_with_dram_ring(
            scfg,
            target,
            zulufs_storage::Tier0DramRingConfig::miniaturized_for_test(16 * 1024 * 1024),
        )
        .await
        .expect("start storage");
        storage_srv
            .refresh_chain_table()
            .await
            .expect("refresh chain table");
        let storage_ep = storage_srv.endpoint().clone();

        Self {
            _tmp: tmp,
            meta,
            storage_srv,
            storage_ep,
        }
    }

    async fn connect_client(&self, l1_dir: Option<std::path::PathBuf>) -> Arc<ZulufsClient> {
        let mut cfg = ZulufsClientConfig::new(vec![self.meta.endpoint().clone()]);
        cfg.buffer_pool = BufferPoolConfig::default();
        if let Some(dir) = l1_dir {
            cfg.l1_cache = Some(L1CacheConfig::new(dir, 16 * 1024 * 1024));
        }
        ZulufsClient::connect(cfg).await.expect("connect client")
    }

    async fn shutdown(self) {
        self.storage_srv.shutdown();
        self.meta.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn l1_close_to_open_writer_bypass_crc_evict_and_coherence_bus() {
    let cluster = MiniCluster::start().await;
    let l1_tmp = TempDir::new().expect("l1 tmp");
    let client = cluster.connect_client(Some(l1_tmp.path().join("l1"))).await;
    let fuse_rec = RecordingFuseInvalidator::new();
    client
        .coherence()
        .register_fuse_invalidator(fuse_rec.clone());

    // 1. Create a file (> 64 KiB -> DirectUnbuffered), write, and keep writer open (`writer_count == 1`).
    let (wfh, _attr) = client
        .create(InodeId::ROOT, "weights.bin", 0o644, Some(300 * 1024))
        .await
        .expect("create");
    let data_v1: Vec<u8> = (0..(300 * 1024)).map(|i| ((i * 7) % 251) as u8).collect();
    assert_eq!(
        client.pwrite(&wfh, 0, &data_v1).await.expect("pwrite"),
        data_v1.len()
    );
    client.fsync(&wfh).await.expect("fsync");

    // While writer handle is open (`writer_count > 0`), reader handle MUST bypass `L1`!
    let (rfh_open_writer, open_resp) = client
        .open(wfh.inode_id, false, false, None)
        .await
        .expect("open rd while writing");
    assert!(open_resp.writer_count >= 1);
    let read_while_writing = client
        .pread_handle(&rfh_open_writer, 0, data_v1.len())
        .await
        .expect("read while writing");
    assert_eq!(read_while_writing, data_v1);
    let st_bypass = client.l1_cache().unwrap().stats();
    assert!(
        st_bypass.bypasses_active_writer >= 1 && st_bypass.inserts == 0,
        "L1 must bypass while writer_count > 0: {st_bypass:?}"
    );
    client.close(&rfh_open_writer).await.expect("close rfh1");

    // 2. Close writer -> file is sealed (`writer_count == 0`, `data_generation` bumped!).
    client.close(&wfh).await.expect("close wfh");
    let (rfh_sealed, sealed_resp) = client
        .open(wfh.inode_id, false, false, None)
        .await
        .expect("open sealed");
    assert_eq!(sealed_resp.writer_count, 0);

    // First read populates 2 aligned 256 KiB blocks (`256 KiB` + `44 KiB`), recording storage peer!
    let recorded_peers = Arc::new(Mutex::new(Vec::new()));
    let rec_clone = Arc::clone(&recorded_peers);
    let got_miss = with_peer_recorder(
        Arc::new(move |ep| rec_clone.lock().push(ep.clone())),
        client.pread_handle(&rfh_sealed, 0, data_v1.len()),
    )
    .await
    .expect("sealed miss");
    assert_eq!(got_miss, data_v1);
    assert!(
        recorded_peers.lock().contains(&cluster.storage_ep),
        "PeerRecorder must capture storage peer pre-dispatch"
    );
    let st_after_fill = client.l1_cache().unwrap().stats();
    assert_eq!(st_after_fill.inserts, 2);

    // Second read hits `L1DiskCache` (0 storage RPCs, 0 Meta RPCs)!
    recorded_peers.lock().clear();
    let got_hit = with_peer_recorder(
        Arc::new({
            let rp = Arc::clone(&recorded_peers);
            move |ep| rp.lock().push(ep.clone())
        }),
        client.pread_handle(&rfh_sealed, 1024, 8192),
    )
    .await
    .expect("sealed hit");
    assert_eq!(got_hit, data_v1[1024..1024 + 8192]);
    assert!(
        recorded_peers.lock().is_empty(),
        "L1 hit must issue 0 storage RPCs"
    );
    assert!(client.l1_cache().unwrap().stats().hits >= 1);

    // 3. Corrupt local L1 cache file on disk -> CRC32C check detects, evicts, and falls back!
    let blk0_path = client.l1_cache().unwrap().block_path(L1BlockKey {
        inode_id: wfh.inode_id,
        data_generation: rfh_sealed.open_data_generation,
        chunk_idx: 0,
        block_idx: 0,
    });
    let mut raw = std::fs::read(&blk0_path).expect("read l1 file");
    raw[100] ^= 0xFF;
    std::fs::write(&blk0_path, &raw).expect("corrupt l1 file");
    let got_recovered = client
        .pread_handle(&rfh_sealed, 0, 4096)
        .await
        .expect("crc fallback");
    assert_eq!(got_recovered, data_v1[..4096]);
    assert!(client.l1_cache().unwrap().stats().crc_corruptions >= 1);

    // 4. Same-daemon `MutationOrigin::Fuse` vs `MutationOrigin::Usrbio` coherence!
    fuse_rec.clear();
    let (w2, _) = client
        .open_with_origin(wfh.inode_id, true, false, None, MutationOrigin::Fuse)
        .await
        .expect("open fuse write");
    let patch = vec![0xEE; 4096];
    client
        .pwrite_with_origin(&w2, 0, &patch, MutationOrigin::Fuse)
        .await
        .expect("fuse pwrite");
    assert!(
        fuse_rec.inodes.lock().is_empty() && fuse_rec.entries.lock().is_empty(),
        "MutationOrigin::Fuse must NEVER emit FUSE_NOTIFY_INVAL_* (i_rwsem deadlock guard!)"
    );
    // Meanwhile `rfh_sealed` on the same daemon immediately bypasses L1 and sees `patch`!
    let fresh_read = client
        .pread_handle(&rfh_sealed, 0, 4096)
        .await
        .expect("read after same-daemon write");
    assert_eq!(fresh_read, patch);
    client
        .close_with_origin(&w2, MutationOrigin::Fuse)
        .await
        .expect("close w2");
    client.close(&rfh_sealed).await.expect("close rfh_sealed");

    // 5. `CheckpointWriter` (`MutationOrigin::Usrbio`) MUST notify `FuseInvalidator` on atomic rename!
    fuse_rec.clear();
    let mut ckpt = client
        .create_checkpoint_writer(InodeId::ROOT, "model.pt.tmp", 0o644, Some(4096), 2)
        .await
        .expect("ckpt writer");
    ckpt.write(&[0x42; 4096]).await.expect("ckpt write");
    let sealed_ckpt = ckpt
        .seal_and_atomic_rename(InodeId::ROOT, "model.pt")
        .await
        .expect("seal rename");
    assert!(
        fuse_rec
            .entries
            .lock()
            .iter()
            .any(|(p, n)| *p == InodeId::ROOT && n == "model.pt"),
        "CheckpointWriter atomic rename must fire FUSE invalidate_entry for dst"
    );
    assert!(
        fuse_rec
            .inodes
            .lock()
            .iter()
            .any(|(i, _, _)| *i == sealed_ckpt.inode_id),
        "CheckpointWriter atomic rename must fire FUSE invalidate_inode"
    );

    client.shutdown();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn negative_dentry_cuts_import_storm_rpcs_over_90_percent_and_invalidates_cleanly() {
    let cluster = MiniCluster::start().await;
    let client = cluster.connect_client(None).await;

    let site_pkgs = client
        .mkdir(InodeId::ROOT, "site-packages", 0o755)
        .await
        .expect("mkdir");
    // Simulate 16 workers probing 40 missing module paths each = 640 ENOENT lookups (only 40 unique).
    let mut handles = Vec::new();
    for _worker in 0..16 {
        let c = Arc::clone(&client);
        let dir = site_pkgs.inode_id;
        handles.push(tokio::spawn(async move {
            for i in 0..40 {
                let name = format!("missing_torch_mod_{i}.so");
                let err = c.lookup(dir, &name).await.unwrap_err();
                assert!(matches!(err, ZulufsError::EntryNotFound(_)));
            }
        }));
    }
    for h in handles {
        h.await.expect("join");
    }

    let stats = client.router().negative_dentry_stats();
    let total_lookups = stats.lookup_meta_rpcs + stats.negative_dentry_hits;
    assert_eq!(total_lookups, 640);
    let reduction_pct = (stats.negative_dentry_hits as f64) * 100.0 / (total_lookups as f64);
    assert!(
        reduction_pct >= 90.0,
        "Negative Dentry must cut import storm RPCs >= 90%, got {reduction_pct:.2}% ({stats:?})"
    );

    // Creating a previously negative-cached name MUST immediately invalidate it!
    let (fh, _) = client
        .create(site_pkgs.inode_id, "missing_torch_mod_0.so", 0o644, None)
        .await
        .expect("create previously missing");
    let found = client
        .lookup(site_pkgs.inode_id, "missing_torch_mod_0.so")
        .await
        .expect("lookup must immediately see newly created file");
    assert_eq!(found.inode_id, fh.inode_id);
    client.close(&fh).await.expect("close");

    // Epoch bump invalidates all negative entries for `site_pkgs`!
    client
        .router()
        .observe_dir_partition_epoch(site_pkgs.inode_id, 2);
    let before = client.router().negative_dentry_stats().lookup_meta_rpcs;
    let _ = client
        .lookup(site_pkgs.inode_id, "missing_torch_mod_1.so")
        .await;
    assert_eq!(
        client.router().negative_dentry_stats().lookup_meta_rpcs,
        before + 1,
        "dir_partition_epoch bump must force revalidation on Meta"
    );

    client.shutdown();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn symlink_sandbox_enforces_d064_on_relative_absolute_prefix_and_eloop() {
    // Pure unit checks for `#D064`:
    assert!(validate_symlink_target(2, "../../blobs/sha256", None).is_ok());
    assert!(matches!(
        validate_symlink_target(2, "../../../etc/passwd", None),
        Err(ZulufsError::PermissionDenied(_))
    ));
    // Intermediate `..` escape caught even though final depth >= 0 (`P2-2`)!
    assert!(matches!(
        validate_symlink_target(0, "../mnt/safe", None),
        Err(ZulufsError::PermissionDenied(_))
    ));
    // Absolute symlink rejected when `mountpoint_prefix` is `None`.
    assert!(matches!(
        validate_symlink_target(3, "/etc/passwd", None),
        Err(ZulufsError::PermissionDenied(_))
    ));
    // Prefix-trick `/mnt/zulufs_evil/x` rejected for `/mnt/zulufs` (`P1-6`)!
    let mp = Path::new("/mnt/zulufs");
    assert!(validate_symlink_target(1, "/mnt/zulufs/models/a.bin", Some(mp)).is_ok());
    assert!(matches!(
        validate_symlink_target(1, "/mnt/zulufs_evil/a.bin", Some(mp)),
        Err(ZulufsError::PermissionDenied(_))
    ));
    assert!(matches!(
        validate_symlink_target(1, "/mnt/zulufs/../etc/passwd", Some(mp)),
        Err(ZulufsError::PermissionDenied(_))
    ));
    // Subpath normalization rejects `..`.
    assert_eq!(normalize_subpath("/").unwrap(), Vec::<String>::new());
    assert_eq!(
        normalize_subpath("/tenant_a/sub").unwrap(),
        vec!["tenant_a".to_owned(), "sub".to_owned()]
    );
    assert!(matches!(
        normalize_subpath("/tenant_a/../../etc"),
        Err(ZulufsError::PermissionDenied(_))
    ));

    // End-to-end `resolve_path_sandboxed` including HuggingFace relative symlink + `ELOOP`.
    let cluster = MiniCluster::start().await;
    let client = cluster.connect_client(None).await;
    let blobs = client.mkdir(InodeId::ROOT, "blobs", 0o755).await.unwrap();
    let snaps = client
        .mkdir(InodeId::ROOT, "snapshots", 0o755)
        .await
        .unwrap();
    let rev = client.mkdir(snaps.inode_id, "rev1", 0o755).await.unwrap();
    let (bfh, _) = client
        .create(blobs.inode_id, "sha_abc", 0o644, None)
        .await
        .unwrap();
    client.close(&bfh).await.unwrap();

    client
        .symlink(rev.inode_id, "config.json", "../../blobs/sha_abc")
        .await
        .unwrap();
    let (ino, _attr, _) = client
        .resolve_path_sandboxed(InodeId::ROOT, "snapshots/rev1/config.json", None, true)
        .await
        .expect("valid relative HF symlink resolves");
    assert_eq!(ino, bfh.inode_id);

    // Symlink loop -> `SymlinkLoop` (`ELOOP`)!
    client
        .symlink(InodeId::ROOT, "loop_a", "loop_b")
        .await
        .unwrap();
    client
        .symlink(InodeId::ROOT, "loop_b", "loop_a")
        .await
        .unwrap();
    let loop_err = client
        .resolve_path_sandboxed(InodeId::ROOT, "loop_a", None, true)
        .await
        .unwrap_err();
    assert!(matches!(loop_err, ZulufsError::SymlinkLoop(_)));

    // Escaping symlink stored directly -> rejected by `resolve_path_sandboxed`!
    client
        .symlink(InodeId::ROOT, "evil", "../../../etc/passwd")
        .await
        .unwrap();
    let esc_err = client
        .resolve_path_sandboxed(InodeId::ROOT, "evil", None, true)
        .await
        .unwrap_err();
    assert!(matches!(esc_err, ZulufsError::PermissionDenied(_)));

    client.shutdown();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn negative_dentry_tracks_per_shard_epochs_across_unbalanced_3_way_split() {
    use zulufs_common::{HomeShardId, SplitDirSubrangeReq, dir_name_hash16};
    use zulufs_meta::NamespaceConfig;

    let meta_kv = Arc::new(MemoryEngine::new());
    let meta = MetaServer::start(
        MetaServerConfig {
            shards: vec![HomeShardId(0), HomeShardId(1), HomeShardId(2)],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            ..Default::default()
        },
        meta_kv,
    )
    .await
    .unwrap();
    let mut members = BTreeMap::new();
    members.insert(1, meta.endpoint().clone());
    meta.initialize_cluster(members).await.unwrap();
    for _ in 0..80 {
        if meta.placement().is_leader()
            && [HomeShardId(0), HomeShardId(1), HomeShardId(2)]
                .iter()
                .all(|&sh| meta.namespace_shard(sh).unwrap().is_leader())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace().bootstrap_root().await.unwrap();
    for sh in [HomeShardId(0), HomeShardId(1), HomeShardId(2)] {
        meta.namespace_shard(sh)
            .unwrap()
            .ensure_shard_registered_once()
            .await
            .unwrap();
    }
    let s0 = meta.namespace_shard(HomeShardId(0)).unwrap();

    let mut ccfg = ZulufsClientConfig::new(vec![meta.endpoint().clone()]);
    ccfg.negative_dentry_ttl = Duration::from_secs(30);
    let client = ZulufsClient::connect(ccfg).await.unwrap();

    let dir = client
        .mkdir(InodeId::ROOT, "unbalanced_k3", 0o755)
        .await
        .unwrap()
        .inode_id;
    // Split 1: `[0x8000..=0xFFFF]` -> `Shard 1` (`epoch = 2` on Shard 1).
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    // Split 2: `[0x4000..=0x7FFF]` -> `Shard 2` (`epoch = 3` on Shard 0 & Shard 2, while Shard 1 stays at `epoch = 2`!).
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: dir,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();

    let miss_s0 = (0u32..)
        .map(|i| format!("miss_s0_{i}.so"))
        .find(|n| dir_name_hash16(n.as_bytes()) < 0x4000)
        .unwrap();
    let miss_s2 = (0u32..)
        .map(|i| format!("miss_s2_{i}.so"))
        .find(|n| {
            let h = dir_name_hash16(n.as_bytes());
            (0x4000..0x8000).contains(&h)
        })
        .unwrap();
    let miss_s1 = (0u32..)
        .map(|i| format!("miss_s1_{i}.so"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0x8000)
        .unwrap();

    // Warm `DirMeta` (`max_partition_epoch == 3`) and touch higher-epoch shards first:
    assert!(matches!(
        client.lookup(dir, &miss_s0).await,
        Err(ZulufsError::EntryNotFound(_))
    ));
    assert!(matches!(
        client.lookup(dir, &miss_s2).await,
        Err(ZulufsError::EntryNotFound(_))
    ));
    // Now lookup on lower-epoch `Shard 1` (`parent_dir_partition_epoch == 2 < 3`):
    assert!(matches!(
        client.lookup(dir, &miss_s1).await,
        Err(ZulufsError::EntryNotFound(_))
    ));
    // Subsequent `readdir` across all 3 shards MUST NOT drop `Shard 1`'s `epoch = 2` negative dentry!
    let _ = client.readdir(dir, None, 64).await.unwrap();

    let rpcs_before = client.router().negative_dentry_stats().lookup_meta_rpcs;
    let hits_before = client.router().negative_dentry_stats().negative_dentry_hits;
    for _ in 0..5 {
        assert!(matches!(
            client.lookup(dir, &miss_s1).await,
            Err(ZulufsError::EntryNotFound(_))
        ));
        assert!(matches!(
            client.lookup(dir, &miss_s2).await,
            Err(ZulufsError::EntryNotFound(_))
        ));
    }
    let st_after = client.router().negative_dentry_stats();
    assert_eq!(
        st_after.lookup_meta_rpcs, rpcs_before,
        "lower-epoch Shard 1 negative dentries must be cached and survive K=3 readdir"
    );
    assert_eq!(st_after.negative_dentry_hits, hits_before + 10);

    // Bumping ONLY `Shard 2`'s epoch (`5 -> 6`) invalidates `miss_s2` while keeping `miss_s1` (`epoch = 3`) cached!
    client
        .router()
        .observe_shard_dir_partition_epoch(dir, HomeShardId(2), 6);
    let rpcs_mid = client.router().negative_dentry_stats().lookup_meta_rpcs;
    let _ = client.lookup(dir, &miss_s1).await;
    assert_eq!(
        client.router().negative_dentry_stats().lookup_meta_rpcs,
        rpcs_mid,
        "Shard 2 epoch bump must not evict Shard 1 negative dentry"
    );
    let _ = client.lookup(dir, &miss_s2).await;
    assert_eq!(
        client.router().negative_dentry_stats().lookup_meta_rpcs,
        rpcs_mid + 1,
        "Shard 2 epoch bump must force revalidation on Shard 2"
    );

    // Directory-wide `observe_dir_partition_epoch(dir, 7)` raises the floor across ALL shards!
    client.router().observe_dir_partition_epoch(dir, 7);
    let rpcs_floor = client.router().negative_dentry_stats().lookup_meta_rpcs;
    let _ = client.lookup(dir, &miss_s1).await;
    assert_eq!(
        client.router().negative_dentry_stats().lookup_meta_rpcs,
        rpcs_floor + 1,
        "directory-wide observe_dir_partition_epoch must invalidate all shards including Shard 1"
    );

    // Symmetric unbalanced `K = 3` split where non-home `Shard 1` cascade-splits to `Shard 2`
    // while `dir.home_shard()` (`Shard 0`) remains at lower `partition_epoch == 2`:
    // `Shard 0`'s negative dentries MUST survive `Shard 1 -> Shard 2`'s split, `getattr(dir)`,
    // `get_or_fetch_dir_meta`, `create` on `Shard 0`, and `readdir(dir)`!
    let dir_sym = client
        .mkdir(InodeId::ROOT, "unbalanced_k3_remote_cascade", 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: dir_sym,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    let sym_miss_s0 = (0u32..)
        .map(|i| format!("sym_miss_s0_{i}.so"))
        .find(|n| dir_name_hash16(n.as_bytes()) < 0x8000)
        .unwrap();
    let sym_miss_s1 = (0u32..)
        .map(|i| format!("sym_miss_s1_{i}.so"))
        .find(|n| {
            let h = dir_name_hash16(n.as_bytes());
            (0x8000..0xC000).contains(&h)
        })
        .unwrap();
    let sym_miss_s2 = (0u32..)
        .map(|i| format!("sym_miss_s2_{i}.so"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0xC000)
        .unwrap();

    // Cache negative dentries on `Shard 0` (`ep = 2`) and `Shard 1` (`ep = 2`) BEFORE `Shard 1 -> Shard 2` split:
    assert!(matches!(
        client.lookup(dir_sym, &sym_miss_s0).await,
        Err(ZulufsError::EntryNotFound(_))
    ));
    assert!(matches!(
        client.lookup(dir_sym, &sym_miss_s1).await,
        Err(ZulufsError::EntryNotFound(_))
    ));

    // Now `Shard 1` cascade-splits `[0xC000..=0xFFFF]` -> `Shard 2` (`ep = 3`, while `Shard 0` stays `ep = 2`!):
    let s1 = meta.namespace_shard(HomeShardId(1)).unwrap();
    s1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: dir_sym,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();

    // Refresh via `getattr(dir_sym)` (`dir_partition_epoch == 3`), `lookup(&sym_miss_s2)`, and `readdir(dir_sym)`:
    let _ = client.getattr(dir_sym).await.unwrap();
    assert!(matches!(
        client.lookup(dir_sym, &sym_miss_s2).await,
        Err(ZulufsError::EntryNotFound(_))
    ));
    let _ = client.readdir(dir_sym, None, 64).await.unwrap();

    // `sym_miss_s0` on `Shard 0` (`partition_epoch == 2`) MUST still be a negative-dentry HIT (`0` RPCs),
    // whereas `sym_miss_s1` on `Shard 1` (`2 -> 3`) MUST revalidate (`+1` RPC)!
    let rpcs_pre_s0 = client.router().negative_dentry_stats().lookup_meta_rpcs;
    assert!(matches!(
        client.lookup(dir_sym, &sym_miss_s0).await,
        Err(ZulufsError::EntryNotFound(_))
    ));
    assert_eq!(
        client.router().negative_dentry_stats().lookup_meta_rpcs,
        rpcs_pre_s0,
        "home_shard (Shard 0) negative dentry must NOT be evicted when Shard 1 splits to Shard 2"
    );
    assert!(matches!(
        client.lookup(dir_sym, &sym_miss_s1).await,
        Err(ZulufsError::EntryNotFound(_))
    ));
    assert_eq!(
        client.router().negative_dentry_stats().lookup_meta_rpcs,
        rpcs_pre_s0 + 1,
        "Shard 1 negative dentry must revalidate after Shard 1 -> Shard 2 split"
    );

    // Explicit `invalidate_dir_meta(dir_sym)` must prevent serving negative dentries without cached `DirMeta`:
    client.router().invalidate_dir_meta(dir_sym);
    assert!(
        !client.router().check_negative_dentry(dir_sym, &sym_miss_s0),
        "check_negative_dentry must return false when DirMeta is uncached after invalidate_dir_meta"
    );

    client.shutdown();
    meta.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nonhome_cascading_split_abort_syncs_home_epoch_for_client_readdir_lookup_cache_and_rmdir()
{
    use zulufs_common::{
        DirectoryPartitionRange, FreezeSubrangeReq, GetDirMetaReq, HomeShardId,
        InstallPartitionEntriesReq, SplitDirSubrangeReq, dir_name_hash16,
    };
    use zulufs_meta::NamespaceConfig;

    let meta_kv = Arc::new(MemoryEngine::new());
    let meta = MetaServer::start(
        MetaServerConfig {
            shards: vec![HomeShardId(0), HomeShardId(1), HomeShardId(2)],
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            ..Default::default()
        },
        meta_kv,
    )
    .await
    .unwrap();
    let mut members = BTreeMap::new();
    members.insert(1, meta.endpoint().clone());
    meta.initialize_cluster(members).await.unwrap();
    for _ in 0..80 {
        if meta.placement().is_leader()
            && [HomeShardId(0), HomeShardId(1), HomeShardId(2)]
                .iter()
                .all(|&sh| meta.namespace_shard(sh).unwrap().is_leader())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace().bootstrap_root().await.unwrap();
    for sh in [HomeShardId(0), HomeShardId(1), HomeShardId(2)] {
        meta.namespace_shard(sh)
            .unwrap()
            .ensure_shard_registered_once()
            .await
            .unwrap();
    }
    let s0 = meta.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = meta.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = meta.namespace_shard(HomeShardId(2)).unwrap();

    let mut ccfg = ZulufsClientConfig::new(vec![meta.endpoint().clone()]);
    ccfg.negative_dentry_ttl = Duration::from_secs(30);
    let client = ZulufsClient::connect(ccfg).await.unwrap();

    let dir_name = "cascading_abort_epoch_sync";
    let dir = client
        .mkdir(InodeId::ROOT, dir_name, 0o755)
        .await
        .unwrap()
        .inode_id;
    assert_eq!(dir.home_shard(), HomeShardId(0));

    // Split `[0x8000..=0xFFFF]` -> `Shard 1` (`epoch = 2`).
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    let file_s0 = (0u32..)
        .map(|i| format!("live_s0_{i}.txt"))
        .find(|n| dir_name_hash16(n.as_bytes()) < 0x8000)
        .unwrap();
    let file_s1 = (0u32..)
        .map(|i| format!("live_s1_{i}.txt"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0xC000)
        .unwrap();
    let miss_s0 = (0u32..)
        .map(|i| format!("neg_s0_{i}.so"))
        .find(|n| dir_name_hash16(n.as_bytes()) < 0x8000)
        .unwrap();
    let miss_s1 = (0u32..)
        .map(|i| format!("neg_s1_{i}.so"))
        .find(|n| {
            let h = dir_name_hash16(n.as_bytes());
            (0x8000..0xC000).contains(&h)
        })
        .unwrap();

    let (h0, _a0) = client.create(dir, &file_s0, 0o644, None).await.unwrap();
    client.close(&h0).await.unwrap();
    let (h1, _a1) = client.create(dir, &file_s1, 0o644, None).await.unwrap();
    client.close(&h1).await.unwrap();

    // Case A: Non-home `Shard 1` freezes `[0xC000..=0xFFFF]` -> `Shard 2` (`dest != home_shard`),
    // installs entries onto `Shard 2`, then aborts via `ExpireSplitFreeze`.
    let fdm1 = s1
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: dir,
            freeze_start: 0xC000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(2),
            lease_ms: 500,
        })
        .await
        .unwrap();
    let shipped_ep1 = fdm1.max_partition_epoch() + 1;
    s2.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: dir,
        parent_ino: InodeId::ROOT,
        partition: DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(2), shipped_ep1)
            .unwrap(),
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(550)).await;
    let _ = s1.sweep_expired_freezes_and_trash().await.unwrap();

    assert!(
        s2.get_dir_meta(GetDirMetaReq { dir_ino: dir })
            .await
            .is_err(),
        "aborted destination Shard 2 DirMeta must be removed"
    );
    let dm_home_a = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: dir })
        .await
        .unwrap()
        .dir_meta;
    let dm_s1_a = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: dir })
        .await
        .unwrap()
        .dir_meta;
    let home_s1_part_a = dm_home_a
        .partitions
        .iter()
        .find(|p| p.owner_shard == HomeShardId(1))
        .copied()
        .unwrap();
    let s1_local_part_a = dm_s1_a
        .partitions
        .iter()
        .find(|p| p.owner_shard == HomeShardId(1))
        .copied()
        .unwrap();
    assert_eq!(
        home_s1_part_a, s1_local_part_a,
        "home_shard and non-home Shard 1 must converge on identical partition_epoch after cascading abort"
    );
    assert_eq!(home_s1_part_a.partition_epoch, shipped_ep1);

    // `ZulufsClient::readdir` must immediately succeed without epoch-mismatch retry exhaustion!
    client.router().invalidate_dir_meta(dir);
    let rd_a = client.readdir(dir, None, 64).await.unwrap();
    assert_eq!(rd_a.entries.len(), 2);

    // Negative dentry lookups on both `Shard 0` and `Shard 1` must remain cached across `getattr` + `readdir`!
    assert!(matches!(
        client.lookup(dir, &miss_s0).await,
        Err(ZulufsError::EntryNotFound(_))
    ));
    assert!(matches!(
        client.lookup(dir, &miss_s1).await,
        Err(ZulufsError::EntryNotFound(_))
    ));
    let _ = client.getattr(dir).await.unwrap();
    let _ = client.readdir(dir, None, 64).await.unwrap();
    let rpcs_before_neg = client.router().negative_dentry_stats().lookup_meta_rpcs;
    for _ in 0..3 {
        assert!(matches!(
            client.lookup(dir, &miss_s0).await,
            Err(ZulufsError::EntryNotFound(_))
        ));
        assert!(matches!(
            client.lookup(dir, &miss_s1).await,
            Err(ZulufsError::EntryNotFound(_))
        ));
    }
    assert_eq!(
        client.router().negative_dentry_stats().lookup_meta_rpcs,
        rpcs_before_neg,
        "synchronized partition_epoch on home_shard must preserve client negative-dentry cache"
    );

    // Case B: Unswept `expired_prev_intent` (`Shard 1 -> Shard 2`) overwritten by a second
    // `FreezeSubrange` (`Shard 1 -> Shard 0` without `final_batch = true`), which also expires!
    let _ = s1
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: dir,
            freeze_start: 0xC000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(2),
            lease_ms: 500,
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(550)).await;
    // Overwrite expired `b"W/"` directly via a new `FreezeSubrange` targeting `HomeShardId(0)`
    // without installing `final_batch` on `Shard 0`, then expire & sweep `Shard 1`!
    let fdm2 = s1
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: dir,
            freeze_start: 0xC000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(0),
            lease_ms: 500,
        })
        .await
        .unwrap();
    let shipped_ep2 = fdm2.max_partition_epoch() + 1;
    tokio::time::sleep(Duration::from_millis(550)).await;
    let _ = s1.sweep_expired_freezes_and_trash().await.unwrap();

    let dm_home_b = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: dir })
        .await
        .unwrap()
        .dir_meta;
    let dm_s1_b = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: dir })
        .await
        .unwrap()
        .dir_meta;
    let home_s1_part_b = dm_home_b
        .partitions
        .iter()
        .find(|p| p.owner_shard == HomeShardId(1))
        .copied()
        .unwrap();
    let s1_local_part_b = dm_s1_b
        .partitions
        .iter()
        .find(|p| p.owner_shard == HomeShardId(1))
        .copied()
        .unwrap();
    assert_eq!(home_s1_part_b, s1_local_part_b);
    assert_eq!(home_s1_part_b.partition_epoch, shipped_ep2);

    let rd_b = client.readdir(dir, None, 64).await.unwrap();
    assert_eq!(rd_b.entries.len(), 2);

    // Unlink both entries and verify split-directory `rmdir` (`FreezeEmptyPartition`) succeeds cleanly!
    client.unlink(dir, &file_s0).await.unwrap();
    client.unlink(dir, &file_s1).await.unwrap();
    client
        .rmdir(InodeId::ROOT, dir_name)
        .await
        .expect("split-directory rmdir must succeed after non-home cascading split aborts");

    client.shutdown();
    meta.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn adjacent_same_owner_partitions_and_multihop_out_of_order_split_aborts_converge_for_client_and_rmdir()
 {
    use zulufs_common::{
        CommitPartitionSplitReq, DirectoryPartitionRange, FreezeSubrangeReq, GetDirMetaReq,
        HomeShardId, InstallPartitionEntriesReq, SplitDirSubrangeReq, dir_name_hash16,
    };
    use zulufs_meta::NamespaceConfig;

    let meta_kv = Arc::new(MemoryEngine::new());
    let meta = MetaServer::start(
        MetaServerConfig {
            shards: vec![HomeShardId(0), HomeShardId(1), HomeShardId(2)],
            background_sweep_interval: Duration::from_secs(3600),
            namespace: NamespaceConfig {
                home_shard: HomeShardId(0),
                session_grace_ms: 60_000,
                split_threshold: 0,
                trash_retention_ms: 0,
            },
            ..Default::default()
        },
        meta_kv,
    )
    .await
    .unwrap();
    let mut members = BTreeMap::new();
    members.insert(1, meta.endpoint().clone());
    meta.initialize_cluster(members).await.unwrap();
    for _ in 0..80 {
        if meta.placement().is_leader()
            && [HomeShardId(0), HomeShardId(1), HomeShardId(2)]
                .iter()
                .all(|&sh| meta.namespace_shard(sh).unwrap().is_leader())
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    meta.namespace().bootstrap_root().await.unwrap();
    for sh in [HomeShardId(0), HomeShardId(1), HomeShardId(2)] {
        meta.namespace_shard(sh)
            .unwrap()
            .ensure_shard_registered_once()
            .await
            .unwrap();
    }
    let s0 = meta.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = meta.namespace_shard(HomeShardId(1)).unwrap();
    let s2 = meta.namespace_shard(HomeShardId(2)).unwrap();

    let mut ccfg = ZulufsClientConfig::new(vec![meta.endpoint().clone()]);
    ccfg.negative_dentry_ttl = Duration::from_secs(30);
    let client = ZulufsClient::connect(ccfg).await.unwrap();

    // --- Part A: Two distinct adjacent partitions owned by `Shard 1` (`[0x4000..=0x7FFF]` and
    //             `[0x8000..=0xFFFF]`) must NEVER be merged on `home_shard` across cascading split
    //             aborts (`dest != home_shard` AND `dest == home_shard` pre-installed `final_batch`)! ---
    let adj_name = "adjacent_same_owner_abort_dir";
    let adj_dir = client
        .mkdir(InodeId::ROOT, adj_name, 0o755)
        .await
        .unwrap()
        .inode_id;
    // Split 1: `Shard 0` splits `[0x8000..=0xFFFF]` -> `Shard 1`.
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: adj_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    // Split 2: `Shard 0` splits `[0x4000..=0x7FFF]` -> `Shard 1`!
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: adj_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();
    assert_eq!(
        s1.get_dir_meta(GetDirMetaReq { dir_ino: adj_dir })
            .await
            .unwrap()
            .dir_meta
            .partitions
            .iter()
            .filter(|p| p.owner_shard == HomeShardId(1))
            .count(),
        2
    );

    // 1) `Shard 1` freezes `[0xC000..=0xFFFF]` -> `Shard 2` (`dest != home_shard`) and aborts:
    let _ = s1
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: adj_dir,
            freeze_start: 0xC000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(2),
            lease_ms: 500,
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(550)).await;
    let _ = s1.sweep_expired_freezes_and_trash().await.unwrap();

    // 2) `Shard 1` freezes `[0xC000..=0xFFFF]` -> `Shard 0` (`dest == home_shard`), installs
    //    `final_batch = true` on `Shard 0`, and aborts:
    let fdm_adj = s1
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: adj_dir,
            freeze_start: 0xC000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(0),
            lease_ms: 500,
        })
        .await
        .unwrap();
    let shipped_adj_ep = fdm_adj.max_partition_epoch() + 1;
    s0.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: adj_dir,
        parent_ino: InodeId::ROOT,
        partition: DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(0), shipped_adj_ep)
            .unwrap(),
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(550)).await;
    let _ = s1.sweep_expired_freezes_and_trash().await.unwrap();

    let home_s1_parts: Vec<_> = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: adj_dir })
        .await
        .unwrap()
        .dir_meta
        .partitions
        .into_iter()
        .filter(|p| p.owner_shard == HomeShardId(1))
        .collect();
    let local_s1_parts: Vec<_> = s1
        .get_dir_meta(GetDirMetaReq { dir_ino: adj_dir })
        .await
        .unwrap()
        .dir_meta
        .partitions
        .into_iter()
        .filter(|p| p.owner_shard == HomeShardId(1))
        .collect();
    assert_eq!(
        home_s1_parts, local_s1_parts,
        "home_shard must preserve distinct adjacent Shard 1 partitions [0x4000..=0x7FFF] and [0x8000..=0xFFFF]"
    );
    assert_eq!(home_s1_parts.len(), 2);

    // Subsequent `Shard 1 -> Shard 2` split must cleanly apply `UpdateDirPartitionTable` on `Shard 0`
    // (would silently drop if `Shard 0` had collapsed `[0x4000..=0xFFFF]`) AND `rmdir` must succeed!
    let f_upper = (0u32..)
        .map(|i| format!("adj_upper_{i}.txt"))
        .find(|n| dir_name_hash16(n.as_bytes()) >= 0xC000)
        .unwrap();
    let (fh_u, _) = client.create(adj_dir, &f_upper, 0o644, None).await.unwrap();
    client.close(&fh_u).await.unwrap();
    s1.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: adj_dir,
        dest_shard: HomeShardId(2),
    })
    .await
    .unwrap();
    assert!(
        s0.get_dir_meta(GetDirMetaReq { dir_ino: adj_dir })
            .await
            .unwrap()
            .dir_meta
            .partitions
            .iter()
            .any(|p| p.owner_shard == HomeShardId(2)
                && p.start_hash == 0xC000
                && p.end_hash == 0xFFFF),
        "Shard 0 UpdateDirPartitionTable must apply Shard 1 -> Shard 2 split after earlier aborts"
    );
    client.router().invalidate_dir_meta(adj_dir);
    assert_eq!(
        client
            .readdir(adj_dir, None, 64)
            .await
            .unwrap()
            .entries
            .len(),
        1
    );
    client.unlink(adj_dir, &f_upper).await.unwrap();
    client
        .rmdir(InodeId::ROOT, adj_name)
        .await
        .expect("rmdir must succeed when Shard 1 held two adjacent partitions across aborts");

    // --- Part B: Multi-hop out-of-order cascading split abort (`Shard 2 -> Shard 0` `AbortPartitionSplit`
    //             arriving BEFORE `Shard 1 -> Shard 0` `UpdateDirPartitionTable`) ---
    let mh_name = "multihop_ooo_abort_dir";
    let mh_dir = client
        .mkdir(InodeId::ROOT, mh_name, 0o755)
        .await
        .unwrap()
        .inode_id;
    s0.split_dir_subrange(SplitDirSubrangeReq {
        dir_ino: mh_dir,
        dest_shard: HomeShardId(1),
    })
    .await
    .unwrap();

    // `Shard 1` manually executes Freeze-Ship-Switch of `[0xC000..=0xFFFF]` -> `Shard 2` WITHOUT
    // flushing `Shard 1`'s outbox (`UpdateDirPartitionTable` to `Shard 0` stays buffered on `Shard 1`!):
    let fdm_s1 = s1
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: mh_dir,
            freeze_start: 0xC000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(2),
            lease_ms: 20_000,
        })
        .await
        .unwrap();
    let s1_to_s2_ep = fdm_s1.max_partition_epoch() + 1;
    let s1_left =
        DirectoryPartitionRange::new(0x8000, 0xBFFF, HomeShardId(1), s1_to_s2_ep).unwrap();
    let s2_right =
        DirectoryPartitionRange::new(0xC000, 0xFFFF, HomeShardId(2), s1_to_s2_ep).unwrap();
    s2.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: mh_dir,
        parent_ino: InodeId::ROOT,
        partition: s2_right,
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();
    s1.commit_partition_split(CommitPartitionSplitReq {
        dir_ino: mh_dir,
        new_local_partition: s1_left,
        shipped_partition: s2_right,
        migrated_names: Vec::new(),
        delete_by_shipped_range: true,
    })
    .await
    .unwrap();
    // Before `ConfirmPartitionSplit` arrives on `Shard 2`, `s2_right` stays fenced against
    // cascading splits while `Shard 1`'s `UpdateDirPartitionTable` remains buffered for `Shard 0`.
    assert!(matches!(
        s2.freeze_subrange(FreezeSubrangeReq {
            dir_ino: mh_dir,
            freeze_start: 0xE000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(0),
            lease_ms: 500,
        })
        .await,
        Err(ZulufsError::Busy(_))
    ));
    s2.confirm_partition_split(zulufs_common::ConfirmPartitionSplitReq {
        dir_ino: mh_dir,
        partition: s2_right,
    })
    .await
    .unwrap();

    // Now `Shard 2` freezes `[0xE000..=0xFFFF]` -> `Shard 0` (and pre-installs `final_batch = true`
    // onto `Shard 0`), then expires & delivers `Shard 2 -> Shard 0` `AbortPartitionSplit` BEFORE
    // `Shard 1`'s `UpdateDirPartitionTable` is delivered to `Shard 0`!
    let fdm_s2 = s2
        .freeze_subrange(FreezeSubrangeReq {
            dir_ino: mh_dir,
            freeze_start: 0xE000,
            freeze_end: 0xFFFF,
            dest_shard: HomeShardId(0),
            lease_ms: 500,
        })
        .await
        .unwrap();
    let s2_abort_ep = fdm_s2.max_partition_epoch() + 1;
    s0.install_partition_entries(InstallPartitionEntriesReq {
        dir_ino: mh_dir,
        parent_ino: InodeId::ROOT,
        partition: DirectoryPartitionRange::new(0xE000, 0xFFFF, HomeShardId(0), s2_abort_ep)
            .unwrap(),
        quota_root_ino: None,
        entries: Vec::new(),
        append_batch: false,
        final_batch: true,
    })
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(550)).await;
    let _ = s2.sweep_expired_freezes_and_trash().await.unwrap();

    // Now flush `Shard 1`'s delayed `UpdateDirPartitionTable(ep = s1_to_s2_ep)` to `Shard 0`!
    let _ = s1.run_outbox_delivery_pass().await.unwrap();

    let dm_mh_home = s0
        .get_dir_meta(GetDirMetaReq { dir_ino: mh_dir })
        .await
        .unwrap()
        .dir_meta;
    let dm_mh_s2 = s2
        .get_dir_meta(GetDirMetaReq { dir_ino: mh_dir })
        .await
        .unwrap()
        .dir_meta;
    let home_s2_part = dm_mh_home
        .partitions
        .iter()
        .find(|p| p.owner_shard == HomeShardId(2))
        .copied()
        .expect("Shard 1 UpdateDirPartitionTable must succeed on Shard 0");
    let local_s2_part = dm_mh_s2
        .partitions
        .iter()
        .find(|p| p.owner_shard == HomeShardId(2))
        .copied()
        .unwrap();
    assert_eq!(
        home_s2_part, local_s2_part,
        "out-of-order multi-hop cascading split abort must advance Shard 2 epoch on home_shard"
    );
    assert_eq!(home_s2_part.partition_epoch, s2_abort_ep);

    client.router().invalidate_dir_meta(mh_dir);
    assert!(
        client
            .readdir(mh_dir, None, 64)
            .await
            .unwrap()
            .entries
            .is_empty()
    );
    client
        .rmdir(InodeId::ROOT, mh_name)
        .await
        .expect("split-directory rmdir must succeed after out-of-order multi-hop split abort");

    client.shutdown();
    meta.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn path_limits_reject_oversized_deep_and_nul_paths_early() {
    let huge_2m = "a/".repeat(1_048_576);
    let too_many_comps = format!("{}a", "a/".repeat(256));
    let long_comp = "x".repeat(256);
    let nul_path = "/a\0b";

    let cluster = MiniCluster::start().await;
    let client = cluster.connect_client(None).await;

    for bad in [
        huge_2m.as_str(),
        too_many_comps.as_str(),
        long_comp.as_str(),
        nul_path,
    ] {
        assert!(
            matches!(
                validate_symlink_target(10, bad, None),
                Err(ZulufsError::InvalidArgument(_))
            ),
            "validate_symlink_target must reject bad path (len={})",
            bad.len()
        );
        assert!(
            matches!(normalize_subpath(bad), Err(ZulufsError::InvalidArgument(_))),
            "normalize_subpath must reject bad path (len={})",
            bad.len()
        );
        assert!(
            matches!(
                client
                    .resolve_path_sandboxed(InodeId::ROOT, bad, None, true)
                    .await,
                Err(ZulufsError::InvalidArgument(_))
            ),
            "resolve_path_sandboxed must reject bad path (len={})",
            bad.len()
        );
        assert!(
            matches!(
                client
                    .resolve_parent_sandboxed(InodeId::ROOT, bad, None)
                    .await,
                Err(ZulufsError::InvalidArgument(_))
            ),
            "resolve_parent_sandboxed must reject bad path (len={})",
            bad.len()
        );
    }

    client.shutdown();
    cluster.shutdown().await;
}
