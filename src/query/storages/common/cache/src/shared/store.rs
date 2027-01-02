// Copyright 2021 Datafuse Labs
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

use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Instant;

use databend_common_exception::Result;
use parking_lot::RwLockReadGuard;

use super::pool::PoolStore;
use super::pool::PoolStructure;
use super::pool::Removed;
use crate::CacheKind;
use crate::KindLimit;
use crate::Pool;
use crate::PoolCaps;
use crate::StorageChunkCache;
use crate::Unit;
use crate::backend::InsertOutcome;
use crate::backend::KindEvents;
use crate::backend::KindStats;
use crate::backend::KindStore;
use crate::backend::PoolStats;
use crate::backend::ReclaimStats;
use crate::backend::RejectReason;
use crate::backend::ShrinkReport;
use crate::backend::entry::Entry;
use crate::backend::entry::KeyRef;
use crate::chunk_cache::SharedDataPoolHandle;
use crate::handle::cache_ref::Charge;
use crate::handle::cache_ref::ErasedValue;
use crate::handle::cache_ref::Reservation;
use crate::handle::cache_ref::Usage;

const UNLIMITED: usize = usize::MAX;

/// Entries one reclaim looks at, over every pool: it runs on an allocating thread, so its work
/// is bounded whatever the pools hold. With every entry held, each allocation over the limit
/// spends up to this many steps before the memory manager falls back to killing a query; the
/// reclaims of several threads run at once, on different shards.
const RECLAIM_STEPS: usize = 64 * 1024;

/// Why entries left the cache.
#[derive(Clone, Copy)]
enum Evicted {
    /// For room in the pool, or because a pool cap or kind limit was lowered.
    Capacity,
    /// Reclaimed for queries under memory pressure.
    MemoryPressure,
}

/// The counts behind `KindEvents`. Plain atomics: reclaim runs inside allocations, possibly
/// while the allocating thread holds a lock, so counting must neither lock nor allocate.
#[derive(Default)]
struct EventCounters {
    evicted: [AtomicU64; 2],
    evicted_bytes: [AtomicU64; 2],
    rejected_oversized: AtomicU64,
    rejected_kind_limit: AtomicU64,
    rejected_pool_full_pinned: AtomicU64,
}

impl EventCounters {
    fn evicted(&self, reason: Evicted, bytes: usize) {
        let i = reason as usize;
        self.evicted[i].fetch_add(1, Ordering::Relaxed);
        self.evicted_bytes[i].fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn rejected(&self, reason: RejectReason) {
        let counter = match reason {
            // Every fill of a kind that is off; not worth counting.
            RejectReason::Disabled => return,
            RejectReason::Oversized => &self.rejected_oversized,
            RejectReason::KindLimit => &self.rejected_kind_limit,
            RejectReason::PoolFullPinned => &self.rejected_pool_full_pinned,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> KindEvents {
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        let capacity = Evicted::Capacity as usize;
        let pressure = Evicted::MemoryPressure as usize;
        KindEvents {
            evicted_for_capacity: get(&self.evicted[capacity]),
            evicted_for_capacity_bytes: get(&self.evicted_bytes[capacity]),
            evicted_for_pressure: get(&self.evicted[pressure]),
            evicted_for_pressure_bytes: get(&self.evicted_bytes[pressure]),
            rejected_oversized: get(&self.rejected_oversized),
            rejected_kind_limit: get(&self.rejected_kind_limit),
            rejected_pool_full_pinned: get(&self.rejected_pool_full_pinned),
        }
    }
}

#[derive(Default)]
struct ReclaimCounters {
    count: AtomicU64,
    freed_bytes: AtomicU64,
    millis: AtomicU64,
}

struct KindState {
    usage: Arc<Usage>,
    limit: AtomicUsize,
    events: EventCounters,
}

impl KindState {
    fn limit(&self) -> KindLimit {
        match self.limit.load(Ordering::Relaxed) {
            UNLIMITED => KindLimit::UNLIMITED,
            bytes => KindLimit::bytes(bytes),
        }
    }

    fn set_limit(&self, limit: KindLimit) {
        self.limit
            .store(limit.max_bytes.unwrap_or(UNLIMITED), Ordering::Relaxed);
    }
}

/// Three pools with static byte caps; kinds share their pool's eviction order.
pub struct SharedStore {
    pools: [PoolStore; 3],
    kinds: Box<[KindState]>,
    /// The limit of each kind at construction, by kind index: what `default_limit` restores.
    defaults: Box<[KindLimit]>,
    reclaims: ReclaimCounters,
    /// Combined live byte budget for `Pool::Data` shared across decoded `Pool::Data` entries and
    /// any attached [`StorageChunkCache`] compressed chunks (including reader-held evicted data).
    data_pool_budget: Arc<Usage>,
    chunk_cache: OnceLock<Weak<StorageChunkCache>>,
}

impl SharedStore {
    /// Kinds without an entry in `kind_limits` are bounded only by their pool.
    pub fn new(
        caps: PoolCaps,
        kind_limits: impl IntoIterator<Item = (CacheKind, KindLimit)>,
        shards: usize,
    ) -> Self {
        let kinds: Box<[KindState]> = CacheKind::all()
            .map(|_| KindState {
                usage: Arc::new(Usage::default()),
                limit: AtomicUsize::new(UNLIMITED),
                events: EventCounters::default(),
            })
            .collect();
        let mut defaults: Box<[KindLimit]> =
            CacheKind::all().map(|_| KindLimit::UNLIMITED).collect();
        for (kind, limit) in kind_limits {
            kinds[kind.index()].set_limit(limit);
            defaults[kind.index()] = limit;
        }
        SharedStore {
            pools: Pool::ALL.map(|pool| PoolStore::new(pool, caps.get(pool), shards)),
            kinds,
            defaults,
            reclaims: ReclaimCounters::default(),
            data_pool_budget: Arc::new(Usage::default()),
            chunk_cache: OnceLock::new(),
        }
    }

    /// Links `chunk_cache` to `Pool::Data` using `Weak` handles on both sides (no `Arc` cycle)
    /// so decoded `Pool::Data` values and compressed chunks share a single live byte cap.
    pub(crate) fn link_chunk_cache(self: &Arc<Self>, chunk_cache: &Arc<StorageChunkCache>) {
        let _ = self.chunk_cache.set(Arc::downgrade(chunk_cache));
        chunk_cache.attach_shared_data_pool(SharedDataPoolHandle {
            store: Arc::downgrade(self),
        });
    }

    /// Combined live bytes charged against `Pool::Data` across both `SharedStore` and any linked
    /// [`StorageChunkCache`] (including reader-held evicted entries and chunk slices).
    pub fn data_pool_live_bytes(&self) -> usize {
        self.data_pool_budget.resident()
    }

    pub(crate) fn admit_data_pool(&self) -> RwLockReadGuard<'_, ()> {
        self.pool(Pool::Data).admitting()
    }

    /// Evicts one step across `Pool::Data` and any linked `StorageChunkCache`, targeting whichever
    /// side currently holds more in-cache bytes first (and falling back to the sibling when the
    /// larger side's entries are all pinned by active readers).
    fn evict_data_pool_step(
        &self,
        pool: &PoolStore,
        chunk_cache: Option<&StorageChunkCache>,
        pool_start_shard: usize,
        chunk_start_shard: usize,
        target: usize,
    ) -> bool {
        let Some(chunk_cache) = chunk_cache else {
            return self.evicted(
                pool.evict_batch(pool_start_shard, target),
                Evicted::Capacity,
            ) > 0;
        };
        let (_, store_in_cache) = pool.in_cache();
        let chunk_in_cache = chunk_cache.resident_bytes();
        let evict_store = || {
            self.evicted(
                pool.evict_batch(pool_start_shard, target),
                Evicted::Capacity,
            ) > 0
        };
        let evict_chunks = || chunk_cache.evict_lru_for_budget(chunk_start_shard, target) > 0;
        if store_in_cache >= chunk_in_cache {
            if evict_store() {
                return true;
            }
            evict_chunks()
        } else {
            if evict_chunks() {
                return true;
            }
            evict_store()
        }
    }

    fn evict_data_pool_until(
        &self,
        pool: &PoolStore,
        chunk_cache: Option<&StorageChunkCache>,
        cap: usize,
    ) {
        while let Some(excess) = self
            .data_pool_budget
            .resident()
            .checked_sub(cap)
            .filter(|e| *e > 0)
        {
            if !self.evict_data_pool_step(pool, chunk_cache, pool.next_cursor(), 0, excess) {
                break;
            }
        }
    }

    pub(crate) fn reserve_for_chunk_cache(
        &self,
        chunk_cache: &StorageChunkCache,
        start_shard: usize,
        len: usize,
    ) -> Option<Charge> {
        let pool = self.pool(Pool::Data);
        let pool_cap = pool.cap();
        if pool_cap == 0 {
            // Reachable while holding `admit_data_pool()` only in the startup `data_max_ratio == 0`
            // unpinned-compressed fallback mode (`SharedStore`'s `Pool::Data` is off and admits 0
            // decoded entries, while `chunk_cache` already bounded itself via `own_charge`).
            // Track the allocation in `data_pool_budget` so a later runtime
            // `set_cache_capacity('pool:data', cap)` accounts for any surviving chunks.
            return Some(self.data_pool_budget.charge(len));
        }
        if len > pool_cap {
            return None;
        }
        loop {
            if let Some(charge) = self.data_pool_budget.try_charge(len, pool_cap) {
                return Some(charge);
            }
            let excess = (self.data_pool_budget.resident() + len)
                .saturating_sub(pool_cap)
                .max(1);
            if !self.evict_data_pool_step(
                pool,
                Some(chunk_cache),
                pool.next_cursor(),
                start_shard,
                excess,
            ) {
                return None;
            }
        }
    }

    fn pool(&self, pool: Pool) -> &PoolStore {
        &self.pools[pool.index()]
    }

    /// Sizes of the pool's internal structures; for tests that check they stay bounded.
    pub fn pool_structure(&self, pool: Pool) -> PoolStructure {
        self.pool(pool).structure()
    }

    fn kind(&self, kind: CacheKind) -> &KindState {
        &self.kinds[kind.index()]
    }

    /// Counts entries taken out of a pool as evicted for `reason`, and drops them, outside the
    /// shard locks; returns how many.
    fn evicted(&self, removed: Removed, reason: Evicted) -> usize {
        for (key, entry) in &removed {
            self.kind(key.kind).events.evicted(reason, entry.bytes);
        }
        removed.len()
    }

    fn reject(&self, kind: CacheKind, reason: RejectReason) -> InsertOutcome {
        self.kind(kind).events.rejected(reason);
        InsertOutcome::Rejected(reason)
    }

    /// Evicts unheld entries until the pool's budget is back within `cap`.
    fn evict_until(&self, pool: &PoolStore, cap: usize) {
        // Read once per round: values dropped by readers lower it between two reads.
        while let Some(excess) = pool.usage().resident().checked_sub(cap).filter(|e| *e > 0) {
            let victims = pool.evict_batch(pool.next_cursor(), excess);
            if self.evicted(victims, Evicted::Capacity) == 0 {
                break;
            }
        }
    }

    fn check_admissible(
        &self,
        kind: CacheKind,
        bytes: usize,
    ) -> std::result::Result<(), RejectReason> {
        let limit = self.kind(kind).limit();
        let cap = self.pool(kind.pool()).cap();
        if limit.is_disabled() || cap == 0 {
            return Err(RejectReason::Disabled);
        }
        if bytes > cap / 4 {
            return Err(RejectReason::Oversized);
        }
        Ok(())
    }

    /// Charges `bytes` to the kind's limit, evicting the kind's own entries, coldest first,
    /// as long as that frees room: a kind at its limit turns over like a pool at its cap
    /// rather than refusing new values. Concurrent inserts cannot overshoot the limit.
    fn reserve_kind(
        &self,
        kind: CacheKind,
        pool: &PoolStore,
        shard: usize,
        bytes: usize,
    ) -> Option<Charge> {
        let usage = &self.kind(kind).usage;
        let Some(max) = self.kind(kind).limit().max_bytes else {
            return Some(usage.charge(bytes));
        };
        if bytes > max {
            return None;
        }
        loop {
            if let Some(charge) = usage.try_charge(bytes, max) {
                return Some(charge);
            }
            let excess = (usage.resident() + bytes).saturating_sub(max);
            let victims = pool.evict_kind_batch(kind, shard, excess.max(1));
            if self.evicted(victims, Evicted::Capacity) == 0 {
                return None;
            }
        }
    }

    /// Charges `bytes` to the pool, evicting from `shard` on as long as that frees room.
    fn reserve_pool(
        &self,
        pool: &PoolStore,
        shard: usize,
        bytes: usize,
    ) -> Option<(Charge, Option<Charge>)> {
        if pool.pool() == Pool::Data {
            let chunk_cache = self.chunk_cache.get().and_then(Weak::upgrade);
            loop {
                let cap = pool.cap();
                if let Some(data_charge) = self.data_pool_budget.try_charge(bytes, cap) {
                    let pool_charge = pool.usage().charge(bytes);
                    return Some((pool_charge, Some(data_charge)));
                }
                let excess = (self.data_pool_budget.resident() + bytes)
                    .saturating_sub(cap)
                    .max(1);
                if !self.evict_data_pool_step(pool, chunk_cache.as_deref(), shard, shard, excess) {
                    return None;
                }
            }
        }
        loop {
            if let Some(charge) = pool.usage().try_charge(bytes, pool.cap()) {
                return Some((charge, None));
            }
            let excess = (pool.usage().resident() + bytes).saturating_sub(pool.cap());
            let victims = pool.evict_batch(shard, excess.max(1));
            if self.evicted(victims, Evicted::Capacity) == 0 {
                return None;
            }
        }
    }

    /// Evicts pool by pool, batch by batch, until `relieved`, nothing is left to evict, or
    /// `RECLAIM_STEPS` entries were looked at.
    fn reclaim(&self, relieved: &dyn Fn() -> bool) -> ShrinkReport {
        let mut report = ShrinkReport::default();
        let mut steps = RECLAIM_STEPS;
        for pool in Pool::RECLAIM_ORDER {
            let store = self.pool(pool);
            if store.usage().resident() == 0 {
                continue;
            }
            while steps > 0 {
                let victims = store.reclaim_batch(store.next_cursor(), &mut steps);
                // These entries were unheld when removed under their shard locks. Count only
                // their charges, not changes made by concurrent reclaims or readers.
                let freed: usize = victims.iter().map(|(_, entry)| entry.bytes).sum();
                let evicted = self.evicted(victims, Evicted::MemoryPressure);
                if evicted == 0 {
                    break;
                }
                report.evicted += evicted;
                report.batches += 1;
                report.freed += freed;
                if relieved() {
                    return report;
                }
            }
        }
        report
    }
}

impl KindStore for SharedStore {
    fn is_enabled(&self, kind: CacheKind) -> bool {
        !self.kind(kind).limit().is_disabled() && self.pool(kind.pool()).cap() > 0
    }

    fn get(&self, kind: CacheKind, key: &str) -> Option<ErasedValue> {
        self.pool(kind.pool()).get(KeyRef::new(kind, key))
    }

    fn contains(&self, kind: CacheKind, key: &str) -> bool {
        self.pool(kind.pool()).contains(KeyRef::new(kind, key))
    }

    fn insert(
        &self,
        kind: CacheKind,
        key: &str,
        value: ErasedValue,
        bytes: usize,
    ) -> InsertOutcome {
        let pool = self.pool(kind.pool());
        // From the first look at the bounds until the entry is in: a resize waits for this
        // insert, or this insert sees the new bounds.
        let _admitting = pool.admitting();
        if let Err(reason) = self.check_admissible(kind, bytes) {
            return self.reject(kind, reason);
        }
        let key = KeyRef::new(kind, key);
        let shard = pool.shard_of(key);
        // Both budgets are charged before the value goes in, so concurrent inserts cannot
        // together exceed them. A charge is given back when dropped, also on a rejection.
        let Some(kind_charge) = self.reserve_kind(kind, pool, shard, bytes) else {
            return self.reject(kind, RejectReason::KindLimit);
        };
        let Some((pool_charge, shared_data_charge)) = self.reserve_pool(pool, shard, bytes) else {
            return self.reject(kind, RejectReason::PoolFullPinned);
        };
        let reservation =
            Reservation::with_shared_pool(pool_charge, kind_charge, shared_data_charge);
        let replaced = pool.insert(key, Entry { value, bytes });
        drop(replaced);
        InsertOutcome::Inserted(reservation)
    }

    fn evict(&self, kind: CacheKind, key: &str) -> bool {
        self.pool(kind.pool())
            .remove(KeyRef::new(kind, key))
            .is_some()
    }

    /// Evicts down to the new limit in `resident`, what inserts are checked against, coldest
    /// first. Held entries stay: evicting them frees nothing, and the kind admits nothing new
    /// until enough of them are dropped. A limit of 0 removes every entry.
    fn set_kind_limit(&self, kind: CacheKind, limit: KindLimit) {
        let pool = self.pool(kind.pool());
        let _resizing = pool.resizing();
        let state = self.kind(kind);
        state.set_limit(limit);
        match limit.max_bytes {
            None => {}
            Some(0) => {
                self.evicted(pool.remove_kind(kind), Evicted::Capacity);
            }
            Some(max) => {
                // Read once per round: values dropped by readers lower it between two reads.
                while let Some(excess) = state.usage.resident().checked_sub(max).filter(|e| *e > 0)
                {
                    let victims = pool.evict_kind_batch(kind, pool.next_cursor(), excess);
                    if self.evicted(victims, Evicted::Capacity) == 0 {
                        break;
                    }
                }
            }
        }
    }

    fn set_pool_cap(&self, pool: Pool, bytes: usize) -> Result<()> {
        let store = self.pool(pool);
        let _resizing = store.resizing();
        store.set_cap(bytes);
        if pool == Pool::Data {
            let chunk_cache = self.chunk_cache.get().and_then(Weak::upgrade);
            if let Some(cc) = chunk_cache.as_deref() {
                cc.set_pool_capacity(bytes);
            }
            if bytes == 0 {
                self.evicted(store.remove_all(), Evicted::Capacity);
            } else {
                self.evict_data_pool_until(store, chunk_cache.as_deref(), bytes);
            }
            return Ok(());
        }
        if bytes == 0 {
            self.evicted(store.remove_all(), Evicted::Capacity);
        } else {
            self.evict_until(store, bytes);
        }
        Ok(())
    }

    fn kind_stats(&self, kind: CacheKind) -> KindStats {
        let state = self.kind(kind);
        let (items, in_cache) = self.pool(kind.pool()).kind_in_cache(kind);
        KindStats {
            kind,
            items,
            resident: state.usage.resident(),
            in_cache,
            capacity: state.limit().max_bytes,
            unit: Unit::Bytes,
            events: Some(state.events.snapshot()),
        }
    }

    fn pool_stats(&self) -> Vec<PoolStats> {
        self.pools
            .iter()
            .map(|p| {
                let (items, in_cache) = p.in_cache();
                PoolStats {
                    pool: p.pool(),
                    cap: p.cap(),
                    items,
                    resident: p.usage().resident(),
                    in_cache,
                }
            })
            .collect()
    }

    fn shrink_for_pressure(&self, relieved: &dyn Fn() -> bool) -> ShrinkReport {
        if self.pools.iter().all(|p| p.usage().resident() == 0) {
            return ShrinkReport::default();
        }
        let started = Instant::now();
        let report = self.reclaim(relieved);
        if report.evicted > 0 {
            let reclaims = &self.reclaims;
            reclaims.count.fetch_add(1, Ordering::Relaxed);
            reclaims
                .freed_bytes
                .fetch_add(report.freed as u64, Ordering::Relaxed);
            reclaims
                .millis
                .fetch_add(started.elapsed().as_millis() as u64, Ordering::Relaxed);
        }
        report
    }

    fn default_limit(&self, kind: CacheKind) -> Option<KindLimit> {
        Some(self.defaults[kind.index()])
    }

    fn reclaim_stats(&self) -> Option<ReclaimStats> {
        let get = |c: &AtomicU64| c.load(Ordering::Relaxed);
        Some(ReclaimStats {
            count: get(&self.reclaims.count),
            freed_bytes: get(&self.reclaims.freed_bytes),
            millis: get(&self.reclaims.millis),
        })
    }
}
