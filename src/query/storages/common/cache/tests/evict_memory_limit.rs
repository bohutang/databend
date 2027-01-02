// Copyright 2026 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Dropping the cached copies of deleted objects is not held to the memory limit of the query
//! that deleted them. Own binary for the tracking allocator and the allocation error hook.

use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use bytes::Bytes;
use databend_common_base::mem_allocator::TrackingGlobalAllocator;
use databend_common_base::runtime::LimitMemGuard;
use databend_common_base::runtime::MemStat;
use databend_common_base::runtime::ThreadTracker;
use databend_common_base::set_alloc_error_hook;
use databend_storages_common_cache::CacheFill;
use databend_storages_common_cache::CacheKind;
use databend_storages_common_cache::DiskCache;
use databend_storages_common_cache::DiskCachedStorage;
use databend_storages_common_cache::StorageChunkCache;
use databend_storages_common_cache::kinds::column;
use opendal::Operator;
use opendal::services::Fs;

#[global_allocator]
static ALLOCATOR: TrackingGlobalAllocator = TrackingGlobalAllocator::create();

const PATH: &str = "1/2/_b/block.parquet";
const LIMIT: i64 = 256 << 20;

#[tokio::test(flavor = "current_thread")]
async fn test_evict_objects_at_the_memory_limit_of_the_query() {
    set_alloc_error_hook();
    ThreadTracker::init();
    let dir = tempfile::TempDir::new().unwrap();
    let storage_dir = tempfile::TempDir::new().unwrap();
    let disk = Arc::new(DiskCache::new(dir.path(), 1 << 30, [1 << 20; 3], false).unwrap());
    let op = Operator::new(Fs::default().root(storage_dir.path().to_str().unwrap()))
        .unwrap()
        .finish();
    op.write(PATH, Bytes::from_static(b"deleted"))
        .await
        .unwrap();
    // Populate `StorageChunkCache` as well so `evict_objects` exercises both RAM and disk
    // cache invalidation on a cacheable non-Memory operator under an exhausted query limit.
    let ram_populated = StorageChunkCache::global()
        .read_small_file(&op, PATH, 7, CacheFill::ReadWrite)
        .await
        .unwrap();
    assert_eq!(ram_populated.as_ref(), b"deleted");

    let storage = DiskCachedStorage::with_disk(op.clone(), Some(disk.clone()));
    let kind = CacheKind::of::<column::Data>();
    let key = storage.key(PATH, None);
    assert!(disk.put(kind, &key, Bytes::from_static(b"deleted")).await);
    let deadline = Instant::now() + Duration::from_secs(10);
    while !disk.contains(kind, &key) {
        assert!(Instant::now() < deadline, "the entry was not written");
        std::thread::sleep(Duration::from_millis(5));
    }

    // Enough paths for their keys to take one allocation past the tracker's 4 MiB buffer, which
    // is then charged to the query; the cached one last.
    let mut paths: Vec<String> = (0..200_000).map(|i| format!("{i:0>32}")).collect();
    paths.push(PATH.to_string());

    // A query already at its limit: any allocation charged to it fails.
    let query = MemStat::create("deleting-query".to_string());
    query.set_limit(LIMIT, false);
    {
        let _unlimited = LimitMemGuard::enter_unlimited();
        query.record_memory::<false>(LIMIT, 0).unwrap();
    }
    let mut payload = ThreadTracker::new_tracking_payload();
    payload.mem_stat = Some(query.clone());
    let evicted = {
        let _tracking = ThreadTracker::tracking(payload);
        ThreadTracker::tracking_future(storage.evict_objects(&paths))
    };
    evicted.await.unwrap();
    assert!(!disk.contains(kind, &key));
    op.write(PATH, Bytes::from_static(b"fresh!!"))
        .await
        .unwrap();
    let after = StorageChunkCache::global()
        .read_small_file(&op, PATH, 7, CacheFill::ReadOnly)
        .await
        .unwrap();
    assert_eq!(after.as_ref(), b"fresh!!");

    let _unlimited = LimitMemGuard::enter_unlimited();
    query.rollback(LIMIT);
}

#[test]
fn test_chunk_cache_streaming_scan_does_not_accumulate_query_mem_stat() {
    set_alloc_error_hook();
    ThreadTracker::init();
    let storage_dir = tempfile::TempDir::new().unwrap();
    let cache = StorageChunkCache::with_capacity(64 << 20);
    let block_bytes = 2 << 20;
    let block_count = 8usize;
    let query = MemStat::create("streaming-cold-scan".to_string());
    query.set_limit(8 << 20, false);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let op = Operator::new(Fs::default().root(storage_dir.path().to_str().unwrap()))
            .unwrap()
            .finish();
        for i in 0..block_count {
            let path = format!("stream/block_{i}.parquet");
            op.write(&path, vec![(i as u8).wrapping_add(1); block_bytes])
                .await
                .unwrap();
        }

        // Hard 8 MiB per-query limit while streaming 16 MiB of cold 2 MiB blocks into a 64 MiB
        // global chunk cache: cached chunks must be charged to GLOBAL_MEM_STAT, not retained on
        // the loading query's MemStat across blocks.
        let settings = databend_storages_common_io::ReadSettings::default();
        // Initialize one-time global I/O metric registries outside the tracked query so exact
        // byte and Arc<MemStat> assertions measure `StorageChunkCache` retention alone.
        op.write("stream/warmup.parquet", vec![0_u8; 4096])
            .await
            .unwrap();
        let _ = cache
            .read_units(
                &op,
                "stream/warmup.parquet",
                &[(0_u32, 0..4096)],
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        cache.evict_objects(&op, &["stream/warmup.parquet".to_string()]);

        for i in 0..block_count {
            let path = format!("stream/block_{i}.parquet");
            let units = vec![
                (0_u32, 0..(1 << 20)),
                (1_u32, (1 << 20)..(block_bytes as u64)),
            ];
            let mut payload = ThreadTracker::new_tracking_payload();
            payload.mem_stat = Some(query.clone());
            let read_fut = {
                let _tracking = ThreadTracker::tracking(payload);
                ThreadTracker::tracking_future(cache.read_units(
                    &op,
                    &path,
                    &units,
                    CacheFill::ReadWrite,
                    &settings,
                ))
            };
            let res = read_fut.await.unwrap();
            assert!(res.cached.is_empty());
            assert_eq!(res.fetched.columns_chunk_offsets.len(), 2);
            drop(res);
        }
    });
    drop(rt);
    let _ = databend_common_base::runtime::MemStatBuffer::flush_current::<false>(0);

    assert_eq!(cache.resident_bytes(), block_count * block_bytes);
    assert_eq!(cache.live_bytes(), block_count * block_bytes);
    assert_eq!(
        query.get_memory_usage(),
        0,
        "cached compressed chunks leaked onto the loading query's MemStat"
    );
    assert_eq!(
        Arc::strong_count(&query),
        1,
        "StorageChunkCache retained an Arc<MemStat> reference to a finished query"
    );
}

#[test]
fn test_reader_held_evicted_chunks_pin_budget_and_fallback_to_query_mem_stat() {
    set_alloc_error_hook();
    ThreadTracker::init();
    let storage_dir = tempfile::TempDir::new().unwrap();
    // 4 MiB total cap across 16 shards => 256 KiB per-shard cap.
    let cache_cap = 4 << 20;
    let unit_bytes = 256 << 10;
    let cache = StorageChunkCache::with_capacity(cache_cap);
    let pin_query = MemStat::create("pin-cache-budget".to_string());
    pin_query.set_limit(16 << 20, false);
    let overflow_query = MemStat::create("overflow-while-pinned".to_string());
    overflow_query.set_limit(16 << 20, false);

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(async {
        let op = Operator::new(Fs::default().root(storage_dir.path().to_str().unwrap()))
            .unwrap()
            .finish();
        let settings = databend_storages_common_io::ReadSettings::default();
        let units = [(0_u32, 0..(unit_bytes as u64))];
        op.write("pin/warmup.parquet", vec![0_u8; 4096])
            .await
            .unwrap();
        let _ = cache
            .read_units(
                &op,
                "pin/warmup.parquet",
                &[(0_u32, 0..4096)],
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        cache.evict_objects(&op, &["pin/warmup.parquet".to_string()]);

        // Read enough distinct 256 KiB blocks while holding every `UnitsRead` so the full 4 MiB
        // cache budget becomes pinned by active reader handles (including any shard collisions
        // whose LRU eviction leaves the buffer alive in `held`).
        let mut held = Vec::new();
        for i in 0..64usize {
            if cache.live_bytes() == cache_cap {
                break;
            }
            let path = format!("pin/hold_{i}.parquet");
            op.write(&path, vec![(i as u8).wrapping_add(1); unit_bytes])
                .await
                .unwrap();
            let mut payload = ThreadTracker::new_tracking_payload();
            payload.mem_stat = Some(pin_query.clone());
            let read_fut = {
                let _tracking = ThreadTracker::tracking(payload);
                ThreadTracker::tracking_future(cache.read_units(
                    &op,
                    &path,
                    &units,
                    CacheFill::ReadWrite,
                    &settings,
                ))
            };
            held.push(read_fut.await.unwrap());
        }
        assert_eq!(cache.live_bytes(), cache_cap);

        // With the entire 4 MiB budget pinned by `held`, reading 4 more 256 KiB blocks (1 MiB)
        // must NOT allocate additional globally-charged buffers beyond `cache_cap`: `live_bytes()`
        // stays capped at `cache_cap`, and the uncached data stays accounted to `overflow_query`.
        let mut overflow_held = Vec::new();
        for i in 0..4usize {
            let path = format!("pin/overflow_{i}.parquet");
            op.write(&path, vec![0xAB; unit_bytes]).await.unwrap();
            let mut payload = ThreadTracker::new_tracking_payload();
            payload.mem_stat = Some(overflow_query.clone());
            let read_fut = {
                let _tracking = ThreadTracker::tracking(payload);
                ThreadTracker::tracking_future(cache.read_units(
                    &op,
                    &path,
                    &units,
                    CacheFill::ReadWrite,
                    &settings,
                ))
            };
            overflow_held.push(read_fut.await.unwrap());
            let _ = databend_common_base::runtime::MemStatBuffer::flush_current::<false>(0);
            assert!(
                cache.live_bytes() <= cache_cap,
                "globally charged live bytes {} exceeded configured cap {}",
                cache.live_bytes(),
                cache_cap
            );
        }
        assert_eq!(cache.live_bytes(), cache_cap);
        assert!(
            overflow_query.get_memory_usage() >= 4 * unit_bytes,
            "expected uncached fallback buffers (>= {}) to stay charged to overflow_query, got {}",
            4 * unit_bytes,
            overflow_query.get_memory_usage()
        );
        drop(overflow_held);
        let _ = databend_common_base::runtime::MemStatBuffer::flush_current::<false>(0);

        // Once the readers release their held buffers, the pinned charges drop back to 0 and
        // fresh reads are admitted into `StorageChunkCache` again without charging the query.
        drop(held);
        assert_eq!(cache.resident_bytes(), 0);
        assert_eq!(cache.live_bytes(), 0);

        op.write("pin/recovered.parquet", vec![0xCD; unit_bytes])
            .await
            .unwrap();
        let recovered_query = MemStat::create("recovered-after-unpin".to_string());
        recovered_query.set_limit(8 << 20, false);
        let mut payload = ThreadTracker::new_tracking_payload();
        payload.mem_stat = Some(recovered_query.clone());
        let read_fut = {
            let _tracking = ThreadTracker::tracking(payload);
            ThreadTracker::tracking_future(cache.read_units(
                &op,
                "pin/recovered.parquet",
                &units,
                CacheFill::ReadWrite,
                &settings,
            ))
        };
        let res = read_fut.await.unwrap();
        drop(res);
        let _ = databend_common_base::runtime::MemStatBuffer::flush_current::<false>(0);
        assert_eq!(cache.resident_bytes(), unit_bytes);
        assert_eq!(cache.live_bytes(), unit_bytes);
        assert_eq!(recovered_query.get_memory_usage(), 0);
    });
    drop(rt);
}

#[test]
fn test_shared_data_pool_pinned_by_decoded_arrays_charges_overflow_to_query_mem_stat() {
    use arrow::array::UInt8Array;
    use databend_common_config::CacheConfig;
    use databend_storages_common_cache::CacheManager;
    use databend_storages_common_cache::CachedColumnArray;
    use databend_storages_common_io::ReadSettings;

    set_alloc_error_hook();
    let dir = tempfile::TempDir::new().unwrap();
    let op = Operator::new(Fs::default().root(dir.path().to_str().unwrap()))
        .unwrap()
        .finish();

    let config = CacheConfig {
        shared_memory_enabled: true,
        data_max_ratio: 10,
        ..CacheConfig::default()
    };
    // `max_server_memory_usage = 160 MiB` with `data_max_ratio = 10` => `pool:data = 16 MiB`.
    let pool_cap = 16 * 1024 * 1024;
    let unit_bytes = 1024 * 1024;
    let manager = CacheManager::try_new(&config, &(160 << 20), "test_pool_pin", false).unwrap();
    let array_cache = manager.cache::<column::Array>();
    let chunk_cache = manager.chunk_cache();
    let storage = DiskCachedStorage::with_caches(op.clone(), None, chunk_cache.clone());
    let kind = CacheKind::of::<column::Data>();
    let settings = ReadSettings::default();

    // Pin 15 MiB of decoded column arrays (`15 * 1 MiB`) in `Pool::Data`.
    let pinned_arrays: Vec<_> = (0..15usize)
        .map(|i| {
            let arr = Arc::new(UInt8Array::from(vec![i as u8; 16]));
            let r = array_cache.put(
                &format!("p_{i}"),
                (CachedColumnArray::Arrow(arr), unit_bytes),
            );
            assert!(r.is_charged());
            r
        })
        .collect();
    assert_eq!(manager.shared_data_pool_live_bytes(), Some(15 * unit_bytes));

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        op.write("shared_0.parquet", vec![0x11; unit_bytes])
            .await
            .unwrap();
        op.write("shared_overflow.parquet", vec![0x22; unit_bytes])
            .await
            .unwrap();
        let units = [(0_u32, 0..(unit_bytes as u64))];

        // The remaining 1 MiB of `pool:data` admits `shared_0.parquet` into `StorageChunkCache`.
        let held_chunk = storage
            .read_units(
                kind,
                "shared_0.parquet",
                &units,
                CacheFill::ReadWrite,
                &settings,
            )
            .await
            .unwrap();
        assert_eq!(chunk_cache.live_bytes(), unit_bytes);
        assert_eq!(manager.shared_data_pool_live_bytes(), Some(pool_cap));

        // Now all 16 MiB (`15 MiB` decoded arrays + `1 MiB` chunk) are pinned: `shared_overflow`
        // must bypass global cache admission and stay charged to `overflow_query`'s `MemStat`.
        let overflow_query = MemStat::create("shared-pool-overflow-query".to_string());
        overflow_query.set_limit(32 << 20, false);
        let mut payload = ThreadTracker::new_tracking_payload();
        payload.mem_stat = Some(overflow_query.clone());
        let read_fut = {
            let _tracking = ThreadTracker::tracking(payload);
            ThreadTracker::tracking_future(storage.read_units(
                kind,
                "shared_overflow.parquet",
                &units,
                CacheFill::ReadWrite,
                &settings,
            ))
        };
        let overflow_res = read_fut.await.unwrap();
        let _ = databend_common_base::runtime::MemStatBuffer::flush_current::<false>(0);
        assert!(overflow_res.cached.is_empty());
        assert_eq!(overflow_res.unit(0).unwrap().len(), unit_bytes);
        assert_eq!(manager.shared_data_pool_live_bytes(), Some(pool_cap));
        assert!(overflow_query.get_memory_usage() >= unit_bytes);
        drop(overflow_res);
        drop(held_chunk);
        drop(pinned_arrays);
        assert_eq!(
            manager.shared_data_pool_live_bytes(),
            Some(15 * unit_bytes + chunk_cache.resident_bytes())
        );
        manager.set_cache_capacity("pool:data", 0).unwrap();
        assert_eq!(manager.shared_data_pool_live_bytes(), Some(0));
    });
    drop(rt);
}
