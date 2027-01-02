//! M5 Step 5.3 Multi-Raft `NamespaceGroup` sharding, Freeze-Ship-Switch dynamic half-split,
//! cross-shard outbox/rename/`SealAndAtomicRename`/`link`/`FreezeEmptyPartition` `rmdir`,
//! directory quotas (`EDQUOT`), and `--trash-hours` delayed trash integration tests.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use tempfile::TempDir;
use zulufs_common::{
    CheckedRenameReq, CreateReq, CrossShardRenameAction, CrossShardRenameCommitReq, ExpectedDentry,
    FreezeSubrangeReq, GetDirMetaReq, GetDirQuotaReq, GetattrReq, HomeShardId, InodeId, LinkReq,
    LookupReq, MkdirReq, PreShardDirReq, PurgeTrashReq, ReaddirReq, RenameReq, RestoreTrashReq,
    RmdirReq, SealAndAtomicRenameReq, SetDirQuotaReq, SetattrReq, SplitDirSubrangeReq, UnlinkReq,
    ZulufsError, dir_name_hash16,
};
use zulufs_kv::MemoryEngine;
use zulufs_meta::{MetaServer, MetaServerConfig, NamespaceConfig};

async fn start_two_shard_meta(trash_hours: u32) -> Arc<MetaServer<MemoryEngine>> {
    let kv = Arc::new(MemoryEngine::new());
    let ns_cfg = NamespaceConfig {
        trash_retention_ms: u64::from(trash_hours) * 3_600_000,
        ..NamespaceConfig::default()
    };
    let cfg = MetaServerConfig {
        node_id: 1,
        bind_addr: "127.0.0.1:0".into(),
        shards: vec![HomeShardId(0), HomeShardId(1)],
        namespace: ns_cfg,
        background_sweep_interval: Duration::from_millis(40),
        ..MetaServerConfig::default()
    };
    let srv = MetaServer::start(cfg, kv).await.expect("start meta");
    let mut members = BTreeMap::new();
    members.insert(1u64, srv.endpoint().clone());
    srv.initialize_cluster(members).await.expect("init cluster");

    for _ in 0..80 {
        if srv.placement().is_leader()
            && srv.namespace_shard(HomeShardId(0)).unwrap().is_leader()
            && srv.namespace_shard(HomeShardId(1)).unwrap().is_leader()
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    srv.namespace_shard(HomeShardId(0))
        .unwrap()
        .bootstrap_root()
        .await
        .expect("bootstrap root");
    // Ensure both shards are registered in PlacementGroup shard map.
    let ep = srv.endpoint().as_str().to_owned();
    for sh in [HomeShardId(0), HomeShardId(1)] {
        srv.placement()
            .register_shard(zulufs_common::PlacementRegisterShardReq {
                shard_id: sh,
                endpoints: vec![ep.clone()],
            })
            .await
            .expect("register shard");
    }
    srv
}

fn pick_names_for_halves() -> (String, String) {
    let mut left = None;
    let mut right = None;
    for i in 0..2000u32 {
        let name = format!("entry_{i:04}");
        let h = dir_name_hash16(name.as_bytes());
        if h <= 0x7FFF && left.is_none() {
            left = Some(name);
        } else if h >= 0x8000 && right.is_none() {
            right = Some(name);
        }
        if left.is_some() && right.is_some() {
            break;
        }
    }
    (left.unwrap(), right.unwrap())
}

#[tokio::test]
async fn m5_dynamic_half_split_freeze_live_left_and_cross_shard_ops() {
    let srv = start_two_shard_meta(0).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();
    let s1 = srv.namespace_shard(HomeShardId(1)).unwrap();

    // 1. Create hot directory on Shard 0 and populate entries spanning both hash halves.
    let hot = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "hotdir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .expect("mkdir hotdir")
        .attr
        .inode_id;

    let mut left_names = Vec::new();
    let mut right_names = Vec::new();
    for i in 0..60u32 {
        let name = format!("f_{i:03}");
        let h = dir_name_hash16(name.as_bytes());
        let resp = s0
            .create(CreateReq {
                parent: hot,
                name: name.clone(),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 101,
                handle_id: u64::from(i) + 1,
                callback_endpoint: None,
                expected_size: Some(64),
                alloc_view_id: 1,
            })
            .await
            .expect("create pre-split");
        s0.close_file(zulufs_common::CloseFileReq {
            inode_id: resp.attr.inode_id,
            session_id: 101,
            handle_id: u64::from(i) + 1,
            write: true,
            final_size: Some(64),
            observed_truncate_seq: 0,
        })
        .await
        .expect("close");
        if h <= 0x7FFF {
            left_names.push(name);
        } else {
            right_names.push(name);
        }
    }
    assert!(!left_names.is_empty() && !right_names.is_empty());

    // 2. Verify Step 1 narrow-range freeze: right half `[0x8000..=0xFFFF]` returns
    //    `StaleDirPartitionEpoch` while left half `[0..=0x7FFF]` remains LIVE & writable!
    let (live_left, frozen_right) = pick_names_for_halves();
    s0.freeze_subrange(FreezeSubrangeReq {
        dir_ino: hot,
        freeze_start: 0x8000,
        freeze_end: 0xFFFF,
        dest_shard: HomeShardId(1),
        lease_ms: 5_000,
    })
    .await
    .expect("freeze right subrange");

    let frozen_err = s0
        .create(CreateReq {
            parent: hot,
            name: frozen_right.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 101,
            handle_id: 9001,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect_err("frozen right half must reject writes");
    assert!(
        matches!(frozen_err, ZulufsError::StaleDirPartitionEpoch { .. }),
        "expected StaleDirPartitionEpoch, got {frozen_err:?}"
    );

    // Left half stays writable while right half is frozen!
    let left_live = s0
        .create(CreateReq {
            parent: hot,
            name: live_left.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 101,
            handle_id: 9002,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect("left half must remain writable during right-half freeze");
    assert_eq!(left_live.attr.inode_id.home_shard(), HomeShardId(0));

    // 3. Execute full Freeze-Ship-Switch half-split onto Shard 1.
    let split = s0
        .split_dir_subrange(SplitDirSubrangeReq {
            dir_ino: hot,
            dest_shard: HomeShardId(1),
        })
        .await
        .expect("split_dir_subrange");
    assert_eq!(split.dir_meta.partitions.len(), 2);
    assert_eq!(split.migrated_entries as usize, right_names.len());

    // Verify exact dentry count sum across Shard 0 + Shard 1 equals `60 + 1 = 61`.
    let rd0 = s0
        .readdir(ReaddirReq {
            parent: hot,
            partition_epoch: None,
            cursor: None,
            limit: 1000,
            hash_range: None,
        })
        .await
        .expect("readdir s0");
    let rd1 = s1
        .readdir(ReaddirReq {
            parent: hot,
            partition_epoch: None,
            cursor: None,
            limit: 1000,
            hash_range: None,
        })
        .await
        .expect("readdir s1");
    assert_eq!(rd0.local_dentry_count + rd1.local_dentry_count, 61);
    assert_eq!(rd0.entries.len() + rd1.entries.len(), 61);

    // 4. Remote partition autonomy: create a brand-new file in the right half directly on Shard 1!
    let created_on_s1 = s1
        .create(CreateReq {
            parent: hot,
            name: frozen_right.clone(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 101,
            handle_id: 9003,
            callback_endpoint: None,
            expected_size: Some(128),
            alloc_view_id: 1,
        })
        .await
        .expect("create on remote partition shard 1");
    assert_eq!(created_on_s1.attr.inode_id.home_shard(), HomeShardId(1));

    // Lookup migrated Shard-0 inode via Shard-1 remote partition (cross-shard getattr hop!).
    let migrated_lookup = s1
        .lookup_dentry(LookupReq {
            parent: hot,
            name: right_names[0].clone(),
        })
        .await
        .expect("lookup migrated entry on s1");
    let migrated_attr = migrated_lookup.attr.expect("migrated attr present");
    assert_eq!(migrated_attr.inode_id.home_shard(), HomeShardId(0));

    // 5. Cross-shard unlink on Shard 1 of a Shard 0 inode -> outbox DecrementNlink -> graveyard!
    s1.unlink(UnlinkReq {
        parent: hot,
        name: right_names[0].clone(),
    })
    .await
    .expect("cross-shard unlink");
    let delivered = s1.run_outbox_delivery_pass().await.expect("deliver outbox");
    assert!(delivered >= 1, "expected outbox DecrementNlink delivery");
    let ga_after = s0
        .getattr(GetattrReq {
            inode_id: migrated_attr.inode_id,
        })
        .await
        .expect("getattr after unlink");
    assert_eq!(ga_after.attr.nlink, 0);

    // 6. Cross-shard `SealAndAtomicRename` from right half (Shard 1) to left half (Shard 0)!
    let target_left_name = format!("{live_left}_sealed");
    let mut chosen_left = target_left_name;
    let mut k = 0u32;
    while dir_name_hash16(chosen_left.as_bytes()) > 0x7FFF {
        k += 1;
        chosen_left = format!("sealed_l_{k}");
    }
    // Forged writer handles on a remote `tmp_ino.home_shard()` must fail atomically in Raft even
    // when a legitimate writer holds the file open (`writer_count == 1`).
    for (bad_session, bad_handle) in [(101u64, 99_999u64), (202u64, 9003u64)] {
        let err = s0
            .seal_and_atomic_rename(SealAndAtomicRenameReq {
                session_id: bad_session,
                handle_id: bad_handle,
                tmp_parent: hot,
                tmp_name: frozen_right.clone(),
                dst_parent: hot,
                dst_name: chosen_left.clone(),
                final_size: 4096,
                observed_truncate_seq: 0,
            })
            .await
            .expect_err("forged cross-shard writer handle must be rejected");
        assert!(
            matches!(err, ZulufsError::StaleHandle(_)),
            "expected StaleHandle for ({bad_session}, {bad_handle}), got {err:?}"
        );
    }
    let ga_before_seal = s1
        .getattr(GetattrReq {
            inode_id: created_on_s1.attr.inode_id,
        })
        .await
        .expect("getattr after forged cross-shard seal");
    assert_eq!(ga_before_seal.attr.size, 0);
    assert_eq!(ga_before_seal.writer_count, 1);
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: hot,
            name: frozen_right.clone(),
        })
        .await
        .expect("lookup untouched tmp")
        .attr
        .is_some()
    );
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: hot,
            name: chosen_left.clone(),
        })
        .await
        .expect("lookup absent dst")
        .attr
        .is_none()
    );
    // A failed rename (e.g., destination is an existing directory) MUST keep the writer handle open
    // on `tmp_ino.home_shard()` so the caller can retry with a valid destination.
    let mut blocking_dir = "blocking_dir_l_0".to_owned();
    let mut b = 0u32;
    while dir_name_hash16(blocking_dir.as_bytes()) > 0x7FFF {
        b += 1;
        blocking_dir = format!("blocking_dir_l_{b}");
    }
    s0.mkdir(MkdirReq {
        parent: hot,
        name: blocking_dir.clone(),
        mode: 0o755,
        uid: 0,
        gid: 0,
    })
    .await
    .expect("create blocking directory on shard 0");
    let rename_err = s0
        .seal_and_atomic_rename(SealAndAtomicRenameReq {
            session_id: 101,
            handle_id: 9003,
            tmp_parent: hot,
            tmp_name: frozen_right.clone(),
            dst_parent: hot,
            dst_name: blocking_dir,
            final_size: 128,
            observed_truncate_seq: 0,
        })
        .await
        .expect_err("cross-shard seal over existing directory must fail");
    assert!(
        matches!(rename_err, ZulufsError::IsADirectory(_)),
        "expected IsADirectory, got {rename_err:?}"
    );
    let ga_after_failed_rename = s1
        .getattr(GetattrReq {
            inode_id: created_on_s1.attr.inode_id,
        })
        .await
        .expect("getattr after failed cross-shard rename");
    assert_eq!(ga_after_failed_rename.writer_count, 1);
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: hot,
            name: frozen_right.clone(),
        })
        .await
        .expect("lookup untouched tmp after failed rename")
        .attr
        .is_some()
    );
    let sealed_attr = s0
        .seal_and_atomic_rename(SealAndAtomicRenameReq {
            session_id: 101,
            handle_id: 9003,
            tmp_parent: hot,
            tmp_name: frozen_right.clone(),
            dst_parent: hot,
            dst_name: chosen_left.clone(),
            final_size: 128,
            observed_truncate_seq: 0,
        })
        .await
        .expect("cross-shard seal_and_atomic_rename retry");
    assert_eq!(sealed_attr.inode_id, created_on_s1.attr.inode_id);
    assert_eq!(sealed_attr.size, 128);
    assert_eq!(
        s1.getattr(GetattrReq {
            inode_id: created_on_s1.attr.inode_id,
        })
        .await
        .expect("getattr after successful seal")
        .writer_count,
        0
    );
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: hot,
            name: frozen_right,
        })
        .await
        .expect("lookup old tmp")
        .attr
        .is_none()
    );
    assert_eq!(
        s0.lookup_dentry(LookupReq {
            parent: hot,
            name: chosen_left.clone(),
        })
        .await
        .expect("lookup renamed dst")
        .attr
        .expect("dst present")
        .inode_id,
        created_on_s1.attr.inode_id
    );

    // 6b. Cross-shard sticky-bit atomic checks (`rename_checked` + direct `InstallDstChecked`).
    let _ = s0
        .setattr(SetattrReq {
            inode_id: hot,
            mode: Some(0o1777),
            uid: Some(0),
            gid: Some(0),
            atime_ns: None,
            mtime_ns: None,
            size: None,
        })
        .await
        .expect("chmod hot 01777");
    let mut xs_src_left = "xs_src_l_0".to_owned();
    let mut sl = 0u32;
    while dir_name_hash16(xs_src_left.as_bytes()) > 0x7FFF {
        sl += 1;
        xs_src_left = format!("xs_src_l_{sl}");
    }
    let mut xs_dst_right = "xs_dst_r_0".to_owned();
    let mut dr = 0u32;
    while dir_name_hash16(xs_dst_right.as_bytes()) < 0x8000 {
        dr += 1;
        xs_dst_right = format!("xs_dst_r_{dr}");
    }
    let attacker_s0 = s0
        .create(CreateReq {
            parent: hot,
            name: xs_src_left.clone(),
            mode: 0o644,
            uid: 2000,
            gid: 2000,
            session_id: 101,
            handle_id: 9101,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect("create attacker src on shard 0")
        .attr;
    let victim_s1 = s1
        .create(CreateReq {
            parent: hot,
            name: xs_dst_right.clone(),
            mode: 0o644,
            uid: 1000,
            gid: 1000,
            session_id: 101,
            handle_id: 9102,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect("create victim dst on shard 1")
        .attr;
    let xs_err = s0
        .rename_checked(CheckedRenameReq {
            req: RenameReq {
                src_parent: hot,
                src_name: xs_src_left.clone(),
                dst_parent: hot,
                dst_name: xs_dst_right.clone(),
            },
            caller_uid: 2000,
            expected_src_inode: attacker_s0.inode_id,
            expected_dst: ExpectedDentry::Absent,
        })
        .await
        .expect_err("cross-shard sticky rename_checked must deny overwrite");
    assert!(
        matches!(xs_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for cross-shard sticky rename, got {xs_err:?}"
    );
    // Inject a stale non-sticky `SyncDirOwnerMode` (version 0 < committed version 1);
    // FSM must ignore it monotonically so all subsequent checked ops still fail closed.
    s1.sync_dir_owner_mode(zulufs_common::SyncDirOwnerModeReq {
        dir_ino: hot,
        uid: 0,
        mode: 0o777,
        version: 0,
    })
    .await
    .expect("stale SyncDirOwnerMode is accepted as monotonic no-op");
    let direct_err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InstallDstChecked {
                intent_id: 999_001,
                dst_parent: hot,
                dst_name: xs_dst_right.clone(),
                entry: zulufs_common::DirEntry {
                    inode_id: attacker_s0.inode_id,
                    file_type: zulufs_common::FileType::Regular,
                    name: xs_dst_right.clone().into(),
                },
                caller_uid: 2000,
                expected_dst: ExpectedDentry::Absent,
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .expect_err("direct InstallDstChecked must reject stale ExpectedDentry::Absent");
    assert!(
        matches!(&direct_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for direct InstallDstChecked (Absent), got {direct_err:?}"
    );
    let direct_inode_err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::InstallDstChecked {
                intent_id: 999_002,
                dst_parent: hot,
                dst_name: xs_dst_right.clone(),
                entry: zulufs_common::DirEntry {
                    inode_id: attacker_s0.inode_id,
                    file_type: zulufs_common::FileType::Regular,
                    name: xs_dst_right.clone().into(),
                },
                caller_uid: 2000,
                expected_dst: ExpectedDentry::Inode(victim_s1.inode_id),
                overwritten_dir_freeze: None,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .expect_err("direct InstallDstChecked with matching victim inode must deny uid 2000");
    assert!(
        matches!(&direct_inode_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for direct InstallDstChecked (Inode), got {direct_inode_err:?}"
    );
    let rm_src_err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::RemoveSrcChecked {
                intent_id: 999_003,
                src_parent: hot,
                src_name: xs_dst_right.clone(),
                expected_inode: victim_s1.inode_id,
                caller_uid: 2000,
                dir_lock_expires_at_ms: None,
            },
        })
        .await
        .expect_err("direct RemoveSrcChecked must deny uid 2000 removing victim on sticky dir");
    assert!(
        matches!(&rm_src_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for direct RemoveSrcChecked, got {rm_src_err:?}"
    );
    let unlink_s1_err = s1
        .unlink_checked(zulufs_common::CheckedUnlinkReq {
            req: zulufs_common::UnlinkReq {
                parent: hot,
                name: xs_dst_right.clone(),
            },
            caller_uid: 2000,
            expected_inode: victim_s1.inode_id,
        })
        .await
        .expect_err("shard 1 unlink_checked must deny uid 2000 removing victim on sticky dir");
    assert!(
        matches!(&unlink_s1_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for shard 1 unlink_checked (uid 2000), got {unlink_s1_err:?}"
    );
    assert_eq!(
        s1.lookup_dentry(LookupReq {
            parent: hot,
            name: xs_dst_right.clone(),
        })
        .await
        .expect("lookup untouched victim")
        .attr
        .expect("victim still present")
        .inode_id,
        victim_s1.inode_id
    );
    s1.unlink_checked(zulufs_common::CheckedUnlinkReq {
        req: zulufs_common::UnlinkReq {
            parent: hot,
            name: xs_dst_right.clone(),
        },
        caller_uid: 1000,
        expected_inode: victim_s1.inode_id,
    })
    .await
    .expect("shard 1 unlink_checked must allow owner uid 1000");
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: hot,
            name: xs_dst_right,
        })
        .await
        .expect("lookup deleted victim")
        .attr
        .is_none(),
        "victim must be gone after owner unlink_checked"
    );

    // Remote parent (shard 0) + remote target inode (shard 0) linked into shard 1 partition:
    // exercises BOTH `PREFIX_DIR_OWNER_MODE` and `remote_target_uid` in `check_fsm_sticky_checked`.
    let mut xs_rt_left = "xs_rt_l_0".to_owned();
    let mut rl = 0u32;
    while dir_name_hash16(xs_rt_left.as_bytes()) > 0x7FFF {
        rl += 1;
        xs_rt_left = format!("xs_rt_l_{rl}");
    }
    let mut xs_rt_right = "xs_rt_r_0".to_owned();
    let mut rr = 0u32;
    while dir_name_hash16(xs_rt_right.as_bytes()) < 0x8000 {
        rr += 1;
        xs_rt_right = format!("xs_rt_r_{rr}");
    }
    let victim_s0 = s0
        .create(CreateReq {
            parent: hot,
            name: xs_rt_left,
            mode: 0o644,
            uid: 1000,
            gid: 1000,
            session_id: 101,
            handle_id: 9103,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect("create victim_s0 on shard 0")
        .attr;
    let _ = s0
        .link(LinkReq {
            inode_id: victim_s0.inode_id,
            new_parent: hot,
            new_name: xs_rt_right.clone(),
        })
        .await
        .expect("hardlink victim_s0 into shard 1 partition");
    let rt_deny_err = s1
        .unlink_checked(zulufs_common::CheckedUnlinkReq {
            req: zulufs_common::UnlinkReq {
                parent: hot,
                name: xs_rt_right.clone(),
            },
            caller_uid: 2000,
            expected_inode: victim_s0.inode_id,
        })
        .await
        .expect_err("shard 1 unlink_checked must deny uid 2000 removing remote-home victim");
    assert!(
        matches!(&rt_deny_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for remote-target unlink_checked (uid 2000), got {rt_deny_err:?}"
    );
    assert_eq!(
        s1.lookup_dentry(LookupReq {
            parent: hot,
            name: xs_rt_right.clone(),
        })
        .await
        .expect("lookup untouched remote-home victim link")
        .attr
        .expect("remote-home victim link still present")
        .inode_id,
        victim_s0.inode_id
    );
    s1.unlink_checked(zulufs_common::CheckedUnlinkReq {
        req: zulufs_common::UnlinkReq {
            parent: hot,
            name: xs_rt_right.clone(),
        },
        caller_uid: 1000,
        expected_inode: victim_s0.inode_id,
    })
    .await
    .expect("shard 1 unlink_checked must allow owner uid 1000 on remote-home victim");
    assert!(
        s1.lookup_dentry(LookupReq {
            parent: hot,
            name: xs_rt_right,
        })
        .await
        .expect("lookup deleted remote-home victim link")
        .attr
        .is_none(),
        "remote-home victim link must be removed after owner unlink_checked"
    );

    // AuthorizeSrcChecked + non-destructive cross-shard denial + authorized end-to-end rename.
    let mut xs_auth_src_r = "xs_auth_src_r_0".to_owned();
    let mut asr = 0u32;
    while dir_name_hash16(xs_auth_src_r.as_bytes()) < 0x8000 {
        asr += 1;
        xs_auth_src_r = format!("xs_auth_src_r_{asr}");
    }
    let mut xs_auth_dst_l = "xs_auth_dst_l_0".to_owned();
    let mut adl = 0u32;
    while dir_name_hash16(xs_auth_dst_l.as_bytes()) > 0x7FFF {
        adl += 1;
        xs_auth_dst_l = format!("xs_auth_dst_l_{adl}");
    }
    let mut xs_moved_r = "xs_moved_r_0".to_owned();
    let mut mr = 0u32;
    while dir_name_hash16(xs_moved_r.as_bytes()) < 0x8000 {
        mr += 1;
        xs_moved_r = format!("xs_moved_r_{mr}");
    }
    let auth_victim_s1 = s1
        .create(CreateReq {
            parent: hot,
            name: xs_auth_src_r.clone(),
            mode: 0o644,
            uid: 1000,
            gid: 1000,
            session_id: 101,
            handle_id: 9104,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect("create auth_victim_s1 on shard 1")
        .attr;
    let auth_dst_s0 = s0
        .create(CreateReq {
            parent: hot,
            name: xs_auth_dst_l.clone(),
            mode: 0o644,
            uid: 2000,
            gid: 2000,
            session_id: 101,
            handle_id: 9105,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect("create auth_dst_s0 on shard 0")
        .attr;
    let auth_direct_err = s1
        .cross_shard_rename_commit(CrossShardRenameCommitReq {
            action: CrossShardRenameAction::AuthorizeSrcChecked {
                intent_id: 999_004,
                src_parent: hot,
                src_name: xs_auth_src_r.clone(),
                expected_inode: auth_victim_s1.inode_id,
                caller_uid: 2000,
            },
        })
        .await
        .expect_err("direct AuthorizeSrcChecked must deny uid 2000 on victim_s1");
    assert!(
        matches!(&auth_direct_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for direct AuthorizeSrcChecked, got {auth_direct_err:?}"
    );
    let nondestructive_err = s0
        .rename_checked(CheckedRenameReq {
            req: RenameReq {
                src_parent: hot,
                src_name: xs_auth_src_r.clone(),
                dst_parent: hot,
                dst_name: xs_auth_dst_l.clone(),
            },
            caller_uid: 2000,
            expected_src_inode: auth_victim_s1.inode_id,
            expected_dst: ExpectedDentry::Inode(auth_dst_s0.inode_id),
        })
        .await
        .expect_err("cross-shard rename_checked must deny unauthorized src without mutating dst");
    assert!(
        matches!(&nondestructive_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied for unauthorized src rename_checked, got {nondestructive_err:?}"
    );
    assert_eq!(
        s1.lookup_dentry(LookupReq {
            parent: hot,
            name: xs_auth_src_r.clone(),
        })
        .await
        .expect("lookup untouched auth_victim_s1")
        .attr
        .expect("auth_victim_s1 still present")
        .inode_id,
        auth_victim_s1.inode_id
    );
    assert_eq!(
        s0.lookup_dentry(LookupReq {
            parent: hot,
            name: xs_auth_dst_l,
        })
        .await
        .expect("lookup untouched auth_dst_s0")
        .attr
        .expect("auth_dst_s0 still present")
        .inode_id,
        auth_dst_s0.inode_id
    );
    // Legitimate cross-shard rename by owner uid 2000 succeeds through AuthorizeSrcChecked ->
    // InstallDstChecked -> RemoveSrcChecked.
    s0.rename_checked(CheckedRenameReq {
        req: RenameReq {
            src_parent: hot,
            src_name: xs_src_left.clone(),
            dst_parent: hot,
            dst_name: xs_moved_r.clone(),
        },
        caller_uid: 2000,
        expected_src_inode: attacker_s0.inode_id,
        expected_dst: ExpectedDentry::Absent,
    })
    .await
    .expect("authorized cross-shard rename_checked must succeed");
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: hot,
            name: xs_src_left,
        })
        .await
        .expect("lookup moved src")
        .attr
        .is_none()
    );
    assert_eq!(
        s1.lookup_dentry(LookupReq {
            parent: hot,
            name: xs_moved_r,
        })
        .await
        .expect("lookup moved dst")
        .attr
        .expect("moved dst present")
        .inode_id,
        attacker_s0.inode_id
    );

    // Sticky-dir `chown`: changing owner to uid 2000 allows uid 2000 to unlink uid 1000's file;
    // changing owner back to uid 0 immediately restores PermissionDenied.
    let mut xs_chown_v2_r = "xs_chown_v2_r_0".to_owned();
    let mut cv2 = 0u32;
    while dir_name_hash16(xs_chown_v2_r.as_bytes()) < 0x8000 {
        cv2 += 1;
        xs_chown_v2_r = format!("xs_chown_v2_r_{cv2}");
    }
    let chown_v2 = s1
        .create(CreateReq {
            parent: hot,
            name: xs_chown_v2_r.clone(),
            mode: 0o644,
            uid: 1000,
            gid: 1000,
            session_id: 101,
            handle_id: 9106,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect("create chown_v2 on shard 1")
        .attr;
    let _ = s0
        .setattr(SetattrReq {
            inode_id: hot,
            mode: Some(0o1777),
            uid: Some(2000),
            gid: Some(0),
            atime_ns: None,
            mtime_ns: None,
            size: None,
        })
        .await
        .expect("chown hot uid 2000");
    s1.unlink_checked(zulufs_common::CheckedUnlinkReq {
        req: zulufs_common::UnlinkReq {
            parent: hot,
            name: xs_auth_src_r,
        },
        caller_uid: 2000,
        expected_inode: auth_victim_s1.inode_id,
    })
    .await
    .expect("new sticky dir owner uid 2000 must be allowed to unlink uid 1000 file");
    let _ = s0
        .setattr(SetattrReq {
            inode_id: hot,
            mode: Some(0o1777),
            uid: Some(0),
            gid: Some(0),
            atime_ns: None,
            mtime_ns: None,
            size: None,
        })
        .await
        .expect("chown hot back to uid 0");
    let chown_back_err = s1
        .unlink_checked(zulufs_common::CheckedUnlinkReq {
            req: zulufs_common::UnlinkReq {
                parent: hot,
                name: xs_chown_v2_r,
            },
            caller_uid: 2000,
            expected_inode: chown_v2.inode_id,
        })
        .await
        .expect_err("former sticky dir owner uid 2000 must be denied after chown back to uid 0");
    assert!(
        matches!(&chown_back_err, ZulufsError::PermissionDenied(_)),
        "expected PermissionDenied after sticky dir chown back to uid 0, got {chown_back_err:?}"
    );
    let hot_dom = s0
        .get_dir_owner_mode(zulufs_common::GetDirOwnerModeReq { dir_ino: hot })
        .await
        .expect("get_dir_owner_mode hot");
    assert_eq!(hot_dom.uid, 0);
    assert_eq!(hot_dom.mode, 0o1777);
    assert!(
        hot_dom.version >= 3,
        "expected version >= 3 after chmod + 2x chown, got {}",
        hot_dom.version
    );

    // 7. Cross-shard `link` of Shard 1 inode into Shard 0 partition!
    let mut link_left = "hl_left_0".to_owned();
    let mut j = 0u32;
    while dir_name_hash16(link_left.as_bytes()) > 0x7FFF {
        j += 1;
        link_left = format!("hl_left_{j}");
    }
    let linked = s0
        .link(LinkReq {
            inode_id: created_on_s1.attr.inode_id,
            new_parent: hot,
            new_name: link_left,
        })
        .await
        .expect("cross-shard hardlink");
    assert_eq!(linked.nlink, 2);

    // 8. Pre-sharded directory `rmdir` (`FreezeEmptyPartition`) + cross-shard directory cycle check!
    let preshard = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "preshard_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .expect("mkdir preshard")
        .attr
        .inode_id;
    let preshard_dom = s0
        .get_dir_owner_mode(zulufs_common::GetDirOwnerModeReq { dir_ino: preshard })
        .await
        .expect("get_dir_owner_mode preshard");
    assert_eq!(preshard_dom.uid, 0);
    assert_eq!(preshard_dom.mode, 0o755);
    assert_eq!(preshard_dom.version, 0);
    let dm = s0
        .pre_shard_dir(PreShardDirReq {
            dir_ino: preshard,
            shard_ids: vec![HomeShardId(0), HomeShardId(1)],
        })
        .await
        .expect("pre_shard_dir");
    assert_eq!(dm.dir_meta.partitions.len(), 2);

    // Create child directory inside Shard 1 partition of `preshard_dir`.
    let mut sub_right = "sub_r_0".to_owned();
    let mut r = 0u32;
    while dir_name_hash16(sub_right.as_bytes()) < 0x8000 {
        r += 1;
        sub_right = format!("sub_r_{r}");
    }
    let child_dir = s1
        .mkdir(MkdirReq {
            parent: preshard,
            name: sub_right.clone(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .expect("mkdir child on s1")
        .attr
        .inode_id;
    assert_eq!(child_dir.home_shard(), HomeShardId(1));

    // Directory cycle rejection across shards: renaming `preshard_dir` into `child_dir` must fail!
    let cyc = s1
        .rename(RenameReq {
            src_parent: InodeId::ROOT,
            src_name: "preshard_dir".into(),
            dst_parent: child_dir,
            dst_name: "cycle_boom".into(),
        })
        .await;
    assert!(cyc.is_err(), "cross-shard rename cycle must be rejected");

    // `rmdir` on non-empty split dir must fail (`DirectoryNotEmpty`) and unfreeze cleanly!
    let non_empty = s0
        .rmdir(RmdirReq {
            parent: InodeId::ROOT,
            name: "preshard_dir".into(),
        })
        .await;
    assert!(
        matches!(non_empty, Err(ZulufsError::DirectoryNotEmpty(_))),
        "expected DirectoryNotEmpty, got {non_empty:?}"
    );
    // Remove child dir on s1, then `rmdir preshard_dir` must succeed!
    s1.rmdir(RmdirReq {
        parent: preshard,
        name: sub_right,
    })
    .await
    .expect("rmdir child_dir on s1");
    s0.rmdir(RmdirReq {
        parent: InodeId::ROOT,
        name: "preshard_dir".into(),
    })
    .await
    .expect("rmdir empty split preshard_dir");
    let _ = s0.run_outbox_delivery_pass().await;
    let dm_s1 = s1.get_dir_meta(GetDirMetaReq { dir_ino: preshard }).await;
    assert!(
        dm_s1.is_err(),
        "remote partition should be dropped via outbox"
    );

    srv.shutdown().await;
}

#[tokio::test]
async fn m5_directory_quota_edquot_and_delayed_trash_restore_purge() {
    let _tmp = TempDir::new().unwrap();
    let srv = start_two_shard_meta(24).await;
    let s0 = srv.namespace_shard(HomeShardId(0)).unwrap();

    // 1. Directory Quota (`max_inodes = 2`) -> 3rd create returns `QuotaExceeded` (`EDQUOT`)!
    let qdir = s0
        .mkdir(MkdirReq {
            parent: InodeId::ROOT,
            name: "quota_dir".into(),
            mode: 0o755,
            uid: 0,
            gid: 0,
        })
        .await
        .expect("mkdir qdir")
        .attr
        .inode_id;
    s0.set_dir_quota(SetDirQuotaReq {
        dir_ino: qdir,
        max_bytes: 1024 * 1024,
        max_inodes: 2,
    })
    .await
    .expect("set quota");

    for i in 0..2u32 {
        let resp = s0
            .create(CreateReq {
                parent: qdir,
                name: format!("qfile_{i}"),
                mode: 0o644,
                uid: 0,
                gid: 0,
                session_id: 202,
                handle_id: u64::from(i) + 1,
                callback_endpoint: None,
                expected_size: None,
                alloc_view_id: 1,
            })
            .await
            .expect("create within quota");
        assert_eq!(resp.attr.quota_root_ino, Some(qdir));
    }

    let quota_err = s0
        .create(CreateReq {
            parent: qdir,
            name: "qfile_overflow".into(),
            mode: 0o644,
            uid: 0,
            gid: 0,
            session_id: 202,
            handle_id: 99,
            callback_endpoint: None,
            expected_size: None,
            alloc_view_id: 1,
        })
        .await
        .expect_err("3rd inode must exceed max_inodes=2 quota");
    assert!(
        matches!(quota_err, ZulufsError::QuotaExceeded(_)),
        "expected QuotaExceeded, got {quota_err:?}"
    );
    assert_eq!(
        quota_err.posix_error_kind(),
        zulufs_common::PosixErrorKind::Edquot
    );
    let qresp = s0
        .get_dir_quota(GetDirQuotaReq { dir_ino: qdir })
        .await
        .expect("get quota");
    assert_eq!(qresp.quota.unwrap().used_inodes, 2);

    // 2. Delayed Trash (`--trash-hours = 24`): unlink moves to trash -> restore brings it back!
    s0.unlink(UnlinkReq {
        parent: qdir,
        name: "qfile_0".into(),
    })
    .await
    .expect("unlink into trash");
    assert!(
        s0.lookup_dentry(LookupReq {
            parent: qdir,
            name: "qfile_0".into(),
        })
        .await
        .unwrap()
        .attr
        .is_none()
    );

    let trash = s0.list_trash().await.expect("list trash");
    assert_eq!(trash.items.len(), 1);
    assert_eq!(trash.items[0].original_name, "qfile_0");
    let op_id = trash.items[0].op_id;

    let restored_ino = s0
        .restore_trash(RestoreTrashReq { op_id })
        .await
        .expect("restore trash");
    let looked = s0
        .lookup_dentry(LookupReq {
            parent: qdir,
            name: "qfile_0".into(),
        })
        .await
        .expect("lookup restored")
        .attr
        .expect("restored file must exist");
    assert_eq!(looked.inode_id, restored_ino.inode_id);
    assert!(s0.list_trash().await.unwrap().items.is_empty());

    // Unlink again and purge explicitly!
    s0.unlink(UnlinkReq {
        parent: qdir,
        name: "qfile_0".into(),
    })
    .await
    .expect("unlink again");
    let op_id2 = s0.list_trash().await.unwrap().items[0].op_id;
    let purged = s0
        .purge_trash(PurgeTrashReq {
            op_id: Some(op_id2),
        })
        .await
        .expect("purge trash");
    assert_eq!(purged.purged, 1);
    assert!(s0.list_trash().await.unwrap().items.is_empty());

    // Inode list check for fsck.
    let listed = s0.list_inodes().await.expect("list inodes");
    assert!(listed.live_inodes.contains(&qdir));

    srv.shutdown().await;
}
