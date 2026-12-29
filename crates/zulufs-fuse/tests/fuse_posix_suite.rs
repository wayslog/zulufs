//! M4 `zulufs-fuse` end-to-end POSIX, HuggingFace, `uv`/hardlink, `ADR-0006` boundary guard,
//! `#D064` symlink escape, Linux kernel notify wire layout, and `UsrbioClientBridge` cross-plane
//! coherence integration tests.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tempfile::TempDir;
use zulufs_client::{FuseInvalidator, L1CacheConfig, ZulufsClient, ZulufsClientConfig};
use zulufs_common::{FlockMode, HostId, InodeId, TargetId, ZulufsError};
use zulufs_fuse::{
    FUSE_NOTIFY_INVAL_ENTRY, FUSE_NOTIFY_INVAL_INODE, UsrbioBridgeConfig, UsrbioClientBridge,
    VfsContext, VfsLookupOutcome, VfsSetattr, ZulufsVfs, ZulufsVfsConfig,
    check_fcntl_byte_range_lock, check_shared_writable_mmap, encode_fuse_notify_inval_entry,
    encode_fuse_notify_inval_inode,
};
use zulufs_io::{BufferPoolConfig, IoDriver};
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, PlacementConfig};
use zulufs_storage::{
    StorageRpcServer, StorageRpcServerConfig, StorageTarget, StorageTargetConfig,
};
use zulufs_usrbio::{
    ReadRangeItem, ReadRangeSpec, UsrbioBackend, UsrbioClient, UsrbioClientConfig, UsrbioDaemon,
    UsrbioDaemonConfig,
};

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

struct FuseTestCluster {
    _tmp: TempDir,
    meta: Arc<MetaServer<MemoryEngine>>,
    storage_srv: Arc<StorageRpcServer<MemoryEngine>>,
}

impl FuseTestCluster {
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

        let mut tcfg = StorageTargetConfig::miniaturized_for_test(tmp.path().join("t1"));
        tcfg.target_id = TargetId(1);
        tcfg.virtual_slices = 2;
        tcfg.workers = 2;
        tcfg.direct_io = false;
        tcfg.sync_wal = false;
        tcfg.sync_data_on_write = false;
        let target = Arc::new(
            StorageTarget::open_with_kv(
                tcfg,
                Arc::new(MemoryEngine::new()),
                IoDriver::with_default_portable().expect("driver"),
            )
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

        Self {
            _tmp: tmp,
            meta,
            storage_srv,
        }
    }

    async fn connect_client(&self, l1_dir: Option<PathBuf>) -> Arc<ZulufsClient> {
        let mut cfg = ZulufsClientConfig::new(vec![self.meta.endpoint().clone()]);
        cfg.buffer_pool = BufferPoolConfig::default();
        if let Some(dir) = l1_dir {
            cfg.l1_cache = Some(L1CacheConfig::new(dir, 16 * 1024 * 1024));
        }
        ZulufsClient::connect(cfg).await.expect("connect")
    }

    async fn shutdown(self) {
        self.storage_srv.shutdown();
        self.meta.shutdown().await;
    }
}

#[test]
fn linux_fuse_notify_wire_frames_use_positive_codes_and_nul_terminator() {
    let inode_frame = encode_fuse_notify_inval_inode(42, 0, 4096);
    assert_eq!(inode_frame.len(), 40);
    assert_eq!(
        u32::from_ne_bytes(inode_frame[0..4].try_into().unwrap()),
        40
    );
    assert_eq!(
        i32::from_ne_bytes(inode_frame[4..8].try_into().unwrap()),
        FUSE_NOTIFY_INVAL_INODE
    );
    assert_eq!(FUSE_NOTIFY_INVAL_INODE, 2);
    assert_eq!(
        u64::from_ne_bytes(inode_frame[8..16].try_into().unwrap()),
        0
    );
    assert_eq!(
        u64::from_ne_bytes(inode_frame[16..24].try_into().unwrap()),
        42
    );

    let entry_frame = encode_fuse_notify_inval_entry(1, "model.pt");
    // 16 (hdr) + 16 (inval_entry_out) + 8 ("model.pt") + 1 (NUL) = 41
    assert_eq!(entry_frame.len(), 41);
    assert_eq!(
        u32::from_ne_bytes(entry_frame[0..4].try_into().unwrap()),
        41
    );
    assert_eq!(
        i32::from_ne_bytes(entry_frame[4..8].try_into().unwrap()),
        FUSE_NOTIFY_INVAL_ENTRY
    );
    assert_eq!(FUSE_NOTIFY_INVAL_ENTRY, 3);
    assert_eq!(
        u32::from_ne_bytes(entry_frame[24..28].try_into().unwrap()),
        8
    );
    assert_eq!(&entry_frame[32..40], b"model.pt");
    assert_eq!(entry_frame[40], 0u8);
}

#[test]
fn adr0006_explicit_unsupported_boundary_guards() {
    // Whole-file locks allowed; sub-file overlapping ranges rejected with EOPNOTSUPP!
    assert!(check_fcntl_byte_range_lock(0, u64::MAX).is_ok());
    assert!(check_fcntl_byte_range_lock(0, i64::MAX as u64).is_ok());
    assert!(matches!(
        check_fcntl_byte_range_lock(4096, 8192),
        Err(ZulufsError::UnsupportedOperation(_))
    ));
    assert!(matches!(
        check_fcntl_byte_range_lock(0, 4096),
        Err(ZulufsError::UnsupportedOperation(_))
    ));

    // Shared writable mmap rejected with EOPNOTSUPP; private or read-only allowed!
    assert!(check_shared_writable_mmap(false, true).is_ok());
    assert!(check_shared_writable_mmap(true, false).is_ok());
    assert!(matches!(
        check_shared_writable_mmap(true, true),
        Err(ZulufsError::UnsupportedOperation(_))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fuse_vfs_hf_hub_uv_hardlinks_orphan_inode_and_d064_symlink_escape_suite() {
    let cluster = FuseTestCluster::start().await;
    let client = cluster.connect_client(None).await;
    let fuse_rec = RecordingFuseInvalidator::new();
    client
        .coherence()
        .register_fuse_invalidator(fuse_rec.clone());
    let vfs = ZulufsVfs::new(Arc::clone(&client), ZulufsVfsConfig::default());
    let ctx = VfsContext {
        uid: 1000,
        gid: 1000,
        pid: 4242,
    };

    // 1. HuggingFace Hub simulation: concurrent flock + relative symlink + atomic rename!
    let blobs = vfs.mkdir(ctx, InodeId::ROOT, "blobs", 0o755).await.unwrap();
    let snaps = vfs
        .mkdir(ctx, InodeId::ROOT, "snapshots", 0o755)
        .await
        .unwrap();
    let rev = vfs.mkdir(ctx, snaps.inode_id, "rev1", 0o755).await.unwrap();
    assert_eq!(blobs.uid, 1000);
    assert_eq!(blobs.gid, 1000);

    let (lock_fh, lock_attr) = vfs
        .create(ctx, InodeId::ROOT, "download.lock", 0o644, 0)
        .await
        .unwrap();
    vfs.flock(lock_fh, 101, FlockMode::Exclusive, true)
        .await
        .expect("acquire exclusive flock");
    // Second owner conflicts with EAGAIN (`LockConflict`).
    let (lock_fh2, _) = vfs.open(lock_attr.inode_id, false, false, 0).await.unwrap();
    assert!(matches!(
        vfs.flock(lock_fh2, 202, FlockMode::Exclusive, true).await,
        Err(ZulufsError::LockConflict(_))
    ));
    // Sub-file `setlk` explicitly returns `UnsupportedOperation` (`EOPNOTSUPP`)!
    assert!(matches!(
        vfs.setlk(lock_fh2, 202, 16, 64, FlockMode::Exclusive, true)
            .await,
        Err(ZulufsError::UnsupportedOperation(_))
    ));
    // Releasing `lock_fh` automatically drops its `flock` so `lock_fh2` immediately acquires!
    vfs.release(lock_fh).await.unwrap();
    vfs.flock(lock_fh2, 202, FlockMode::Exclusive, true)
        .await
        .expect("second owner acquires after release");
    vfs.release(lock_fh2).await.unwrap();

    // Write blob `.tmp` -> fsync -> atomic rename -> relative symlink `../../blobs/sha1`.
    let (bfh, _) = vfs
        .create(ctx, blobs.inode_id, "sha1.tmp", 0o644, 0)
        .await
        .unwrap();
    vfs.write(bfh, 0, b"hf-safetensors-header").await.unwrap();
    vfs.fsync(bfh, false).await.unwrap();
    vfs.release(bfh).await.unwrap();
    vfs.rename(blobs.inode_id, "sha1.tmp", blobs.inode_id, "sha1")
        .await
        .unwrap();
    let sym = vfs
        .symlink(ctx, rev.inode_id, "model.safetensors", "../../blobs/sha1")
        .await
        .expect("valid relative HF symlink");
    assert_eq!(
        vfs.readlink(sym.inode_id).await.unwrap(),
        "../../blobs/sha1"
    );

    // 2. `#D064` Symlink escape protection across ALL 4 vectors (`symlink`, `rename`, `link`, dir-move `readlink`)!
    // 2a. Creation escape rejected:
    assert!(matches!(
        vfs.symlink(ctx, rev.inode_id, "bad1", "../../../etc/passwd")
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    // 2b. Renaming deep symlink (`../../blobs/sha1`) to shallow root rejected!
    assert!(matches!(
        vfs.rename(rev.inode_id, "model.safetensors", InodeId::ROOT, "escaped")
            .await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    // 2c. Hardlinking deep symlink into shallow root rejected (`P1-6`)!
    assert!(matches!(
        vfs.link(sym.inode_id, InodeId::ROOT, "escaped_hl").await,
        Err(ZulufsError::PermissionDenied(_))
    ));
    // 2d. Moving parent directory `snapshots/rev1` -> `/rev1` makes `../../blobs/sha1` escape -> `readlink` rejects (`P1-6`)!
    vfs.rename(snaps.inode_id, "rev1", InodeId::ROOT, "rev1_moved")
        .await
        .unwrap();
    assert!(matches!(
        vfs.readlink(sym.inode_id).await,
        Err(ZulufsError::PermissionDenied(_))
    ));

    // 3. `uv`/`pnpm` cross-directory hardlink + `OrphanInode` open-unlinked read/write!
    let cache_dir = vfs
        .mkdir(ctx, InodeId::ROOT, "uv_cache", 0o755)
        .await
        .unwrap();
    let venv_dir = vfs.mkdir(ctx, InodeId::ROOT, "venv", 0o755).await.unwrap();
    let (pkg_fh, pkg_attr) = vfs
        .create(ctx, cache_dir.inode_id, "torch.so", 0o644, 0)
        .await
        .unwrap();
    vfs.write(pkg_fh, 0, b"ELF_TORCH_PAYLOAD").await.unwrap();
    vfs.release(pkg_fh).await.unwrap();
    let hl_attr = vfs
        .link(pkg_attr.inode_id, venv_dir.inode_id, "torch.so")
        .await
        .unwrap();
    assert_eq!(hl_attr.nlink, 2);

    // Open-unlinked `OrphanInode` remains readable & writable until last `release`!
    let (orph_fh, _) = vfs.open(pkg_attr.inode_id, true, false, 0).await.unwrap();
    vfs.unlink(cache_dir.inode_id, "torch.so").await.unwrap();
    vfs.unlink(venv_dir.inode_id, "torch.so").await.unwrap();
    assert!(matches!(
        vfs.lookup(venv_dir.inode_id, "torch.so").await.unwrap(),
        VfsLookupOutcome::Negative { .. }
    ));
    assert_eq!(
        vfs.read(orph_fh, 0, 17).await.unwrap(),
        b"ELF_TORCH_PAYLOAD"
    );
    vfs.release(orph_fh).await.unwrap();

    // `MutationOrigin::Fuse` must NEVER have emitted any `FUSE_NOTIFY_INVAL_*` callbacks (`P0-5`)!
    assert!(fuse_rec.entries.lock().is_empty());
    assert!(fuse_rec.inodes.lock().is_empty());

    // Verify `setattr` + `opendir`/`readdir`/`readdirplus` + `releasedir`.
    let (sfh, sattr) = vfs
        .create(ctx, InodeId::ROOT, "trunc.dat", 0o644, 0)
        .await
        .unwrap();
    vfs.write(sfh, 0, b"0123456789").await.unwrap();
    vfs.release(sfh).await.unwrap();
    let truncated = vfs
        .setattr(
            sattr.inode_id,
            VfsSetattr {
                size: Some(4),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(truncated.size, 4);

    let dh = vfs.opendir(InodeId::ROOT).await.unwrap();
    let ents = vfs.readdirplus(dh, 0, 64).await.unwrap();
    assert!(
        ents.iter()
            .any(|(_, de, _)| de.name.as_ref() == b"trunc.dat")
    );
    vfs.releasedir(dh);

    client.shutdown();
    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dual_plane_usrbio_to_fuse_coherence_tenant_isolation_and_cross_node_flush() {
    let cluster = FuseTestCluster::start().await;
    let tmp = TempDir::new().expect("tmp");
    let client_a = cluster.connect_client(Some(tmp.path().join("l1_a"))).await;
    let client_b = cluster.connect_client(None).await;

    let fuse_rec = RecordingFuseInvalidator::new();
    client_a
        .coherence()
        .register_fuse_invalidator(fuse_rec.clone());
    let vfs_a = ZulufsVfs::new(Arc::clone(&client_a), ZulufsVfsConfig::default());

    // Create two tenant directories `/tenant_a` and `/tenant_b`.
    let ta = client_a
        .mkdir(InodeId::ROOT, "tenant_a", 0o1777)
        .await
        .unwrap();
    let tb = client_a
        .mkdir(InodeId::ROOT, "tenant_b", 0o1777)
        .await
        .unwrap();
    let (bfh, battr) = client_a
        .create(tb.inode_id, "secret.bin", 0o644, None)
        .await
        .unwrap();
    client_a.pwrite(&bfh, 0, b"TENANT_B_SECRET").await.unwrap();
    client_a.close(&bfh).await.unwrap();

    // Start `UsrbioDaemon` backed by `UsrbioClientBridge` sharing `client_a`!
    let bridge: Arc<dyn UsrbioBackend> =
        UsrbioClientBridge::new(Arc::clone(&client_a), UsrbioBridgeConfig::default());
    let sock_path = tmp.path().join("m4.sock");
    let mut dcfg = UsrbioDaemonConfig::new(sock_path.clone());
    dcfg.shm_dir = tmp.path().join("shm");
    let daemon = UsrbioDaemon::start(dcfg, bridge, Arc::clone(client_a.router().transport()))
        .await
        .expect("start usrbio daemon");

    // 1. Cross-plane coherence: USRBIO writes `.tmp` -> `SealAndAtomicRename` -> FUSE sees it
    //    immediately AND `FuseInvalidator` received targeted `inval_entry` + `inval_inode`!
    let mut ucfg = UsrbioClientConfig::new(sock_path.clone());
    ucfg.mount_subpath = "/tenant_a".into();
    let uclient = tokio::task::spawn_blocking(move || UsrbioClient::connect(ucfg))
        .await
        .unwrap()
        .expect("connect tenant_a");

    // Negative-cache `ckpt.pt` on FUSE first!
    assert!(matches!(
        vfs_a.lookup(ta.inode_id, "ckpt.pt").await.unwrap(),
        VfsLookupOutcome::Negative { .. }
    ));
    fuse_rec.clear();

    let (uclient, sealed_ino) = tokio::task::spawn_blocking(move || {
        let (h, _attr) = uclient.create("/ckpt.pt.tmp", 0o644, Some(8192))?;
        uclient.pwrite_handle(h, 0, &[0xAB; 8192])?;
        let (ino, sz) = uclient.seal_and_atomic_rename(h, "/ckpt.pt.tmp", "/ckpt.pt")?;
        assert_eq!(sz, 8192);
        Ok::<_, ZulufsError>((uclient, ino))
    })
    .await
    .unwrap()
    .expect("usrbio seal rename");

    // FUSE immediately sees `/tenant_a/ckpt.pt` (negative cache cleared!) AND received kernel inval!
    let found = vfs_a.lookup(ta.inode_id, "ckpt.pt").await.unwrap();
    match found {
        VfsLookupOutcome::Found(a) => {
            assert_eq!(a.inode_id, sealed_ino);
            assert_eq!(a.size, 8192);
        }
        VfsLookupOutcome::Negative { .. } => {
            panic!("FUSE saw stale negative dentry after USRBIO rename")
        }
    }
    assert!(
        fuse_rec
            .entries
            .lock()
            .iter()
            .any(|(p, n)| *p == ta.inode_id && n == "ckpt.pt"),
        "USRBIO mutation must emit FUSE invalidate_entry"
    );

    // 2. Tenant isolation (`P1-2`): `tenant_a` session passing raw `tenant_b` `InodeId` in
    //    `ReadRangesInode` MUST be rejected with `PermissionDenied` (`EACCES`)!
    let uclient = tokio::task::spawn_blocking(move || {
        let mut dst = vec![0u8; 15];
        let err = uclient
            .read_inode_ranges_into(
                &[ReadRangeSpec {
                    inode_id: battr.inode_id.as_raw(),
                    offset: 0,
                    len: 15,
                    dst_offset: 0,
                }],
                &mut dst,
            )
            .unwrap_err();
        assert!(
            matches!(err, ZulufsError::PermissionDenied(_)),
            "cross-tenant raw InodeId must be rejected with EACCES, got {err:?}"
        );

        // Authorized path read + vectorized `read_ranges_into` inside `/tenant_a` succeeds!
        let mut out = vec![0u8; 1024];
        let n = uclient
            .read_ranges_into(
                &[ReadRangeItem {
                    path: "/ckpt.pt".into(),
                    offset: 0,
                    len: 1024,
                    dst_offset: 0,
                }],
                &mut out,
            )
            .expect("authorized read_ranges_into");
        assert_eq!(n, 1024);
        assert!(out.iter().all(|&b| b == 0xAB));
        uclient
    })
    .await
    .unwrap();

    // 3. Cross-node `ExclusiveBuffered` write on `client_b` -> USRBIO handleless `pread_into` on
    //    `client_a` detects `writer_count > 0`, triggers `< 2 ms` `FlushWriteBuffer`, and reads fresh bytes!
    let (bwfh, _) = client_b
        .create(ta.inode_id, "stream.log", 0o644, None)
        .await
        .unwrap();
    client_b
        .pwrite(&bwfh, 0, b"cross-node-buffered-line\n")
        .await
        .unwrap();

    let uclient = tokio::task::spawn_blocking(move || {
        let mut buf = vec![0u8; 25];
        let n = uclient
            .pread_into("/stream.log", 0, &mut buf)
            .expect("pread cross-node");
        assert_eq!(n, 25);
        assert_eq!(&buf, b"cross-node-buffered-line\n");
        uclient
    })
    .await
    .unwrap();

    drop(uclient);
    client_b.close(&bwfh).await.unwrap();
    daemon.shutdown().await;
    client_b.shutdown();
    client_a.shutdown();
    cluster.shutdown().await;
}
