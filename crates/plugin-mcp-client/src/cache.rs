//! Shared MCP connection and catalog state owned by one loaded [`crate::Mcp`]
//! instance.
//!
//! Ownership, idle grace timers, catalog pinning, and freshness tracking live
//! behind one short-lived mutex. Network I/O, connection startup, retries, and
//! shutdown always run outside the lock.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use rmcp::model::{CacheScope, ProtocolVersion};
use runvil_plugin_sdk::ToolInfo;
use tokio::sync::Notify;
use tokio::task::AbortHandle;

/// Idle grace period before an unowned transport stops and closes.
pub(crate) const CONNECTION_GRACE: Duration = Duration::from_secs(60);

/// Idle grace period before an unowned, unpinned catalog entry is evicted.
pub(crate) const CATALOG_GRACE: Duration = Duration::from_secs(180);

/// Maximum unowned, unpinned catalog entries retained during churn.
pub(crate) const MAX_IDLE_DYNAMIC_CATALOGS: usize = 64;

/// Maximum approximate serialized bytes across unowned, unpinned catalogs.
pub(crate) const MAX_IDLE_DYNAMIC_BYTES: usize = 8 * 1024 * 1024;

/// Monotonic clock source for grace deadlines and cache freshness.
pub(crate) trait Clock: Send + Sync + 'static {
    fn now(&self) -> Duration;
}

/// Process monotonic clock anchored at Plugin load.
pub(crate) struct RealClock {
    start: Instant,
}

impl RealClock {
    pub(crate) fn new() -> Self {
        Self {
            start: Instant::now(),
        }
    }
}

impl Clock for RealClock {
    fn now(&self) -> Duration {
        self.start.elapsed()
    }
}

/// Opaque identifier for a Host attachment or execution run owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct OwnerId(u64);

/// Secret-free key identifying one effective server connection configuration.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct ConnKey {
    pub(crate) namespace: String,
    pub(crate) fingerprint: [u8; 32],
}

/// Key for a retained catalog slot. Pinned slots keep at most one entry per
/// namespace loaded at `RV_PLUGIN_LOAD`; dynamic slots partition by config
/// fingerprint so independent callers do not thrash each other.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum CatalogKey {
    Pinned(String),
    Dynamic {
        namespace: String,
        config_fp: [u8; 32],
    },
}

/// Negotiated protocol era remembered per origin/configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Era {
    Modern,
    Legacy,
}

/// Freshness state of a complete retained `tools/list` snapshot.
#[derive(Clone, Debug)]
pub(crate) struct CatalogFreshness {
    pub(crate) expires_at: Option<Duration>,
    pub(crate) single_use: bool,
    pub(crate) used: bool,
    pub(crate) invalidated: bool,
    pub(crate) saw_subscription_gap: bool,
    pub(crate) is_legacy: bool,
    pub(crate) list_changed_supported: bool,
}

impl CatalogFreshness {
    pub(crate) fn is_fresh(&self, now: Duration, same_connection: bool) -> bool {
        if self.invalidated || self.saw_subscription_gap {
            return false;
        }
        if self.single_use && self.used {
            return false;
        }
        if self.is_legacy {
            return same_connection;
        }
        self.expires_at.is_some_and(|deadline| now < deadline)
    }
}

/// Complete, validated catalog retained independently of live transports.
#[derive(Clone, Debug)]
pub(crate) struct RetainedCatalog {
    pub(crate) destination_id: String,
    pub(crate) config_fp: [u8; 32],
    pub(crate) protocol_version: ProtocolVersion,
    pub(crate) cache_scope: CacheScope,
    pub(crate) tools: BTreeMap<String, Arc<ToolInfo>>,
    pub(crate) freshness: CatalogFreshness,
    pub(crate) approx_bytes: usize,
}

impl RetainedCatalog {
    pub(crate) fn matches(
        &self,
        destination_id: &str,
        config_fp: &[u8; 32],
        protocol_version: &ProtocolVersion,
        list_changed_supported: bool,
    ) -> bool {
        self.destination_id == destination_id
            && self.protocol_version == *protocol_version
            && self.freshness.list_changed_supported == list_changed_supported
            && (self.cache_scope == CacheScope::Public || self.config_fp == *config_fp)
    }
}

/// Bookkeeping for one live or cooling-down transport entry.
struct ConnRecord {
    generation: u64,
    owners: usize,
    active_ops: usize,
    idle_since: Option<Duration>,
    retired: bool,
    abort: Option<AbortHandle>,
}

/// Bookkeeping for one retained catalog slot.
struct CatalogSlot {
    pinned: bool,
    owners: usize,
    idle_since: Option<Duration>,
    last_used: u64,
    entry: Option<RetainedCatalog>,
}

/// Committed interest set and route epochs for one Host or Run owner.
#[derive(Default)]
struct OwnerRecord {
    interests: BTreeMap<String, ConnKey>,
    last_seq: u64,
    parent: Option<OwnerId>,
    last_fp: BTreeMap<String, [u8; 32]>,
    ns_epoch: BTreeMap<String, u64>,
}

struct PoolInner {
    next_owner: u64,
    next_gen: u64,
    next_lru: u64,
    owners: BTreeMap<OwnerId, OwnerRecord>,
    connections: BTreeMap<ConnKey, ConnRecord>,
    catalogs: BTreeMap<CatalogKey, CatalogSlot>,
    eras: BTreeMap<String, Era>,
}

/// Result of committing an owner's interest delta.
#[derive(Debug, Default)]
pub(crate) struct DeltaOutcome {
    /// True when the update was rejected as older than the last committed update.
    pub(crate) stale: bool,
}

/// Process-wide (per loaded `Mcp` instance) cache coordinator.
impl std::fmt::Debug for Pool {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Pool").finish_non_exhaustive()
    }
}

pub(crate) struct Pool {
    clock: Arc<dyn Clock>,
    pinned_namespaces: BTreeSet<String>,
    reaper_wake: Arc<Notify>,
    inner: Mutex<PoolInner>,
}

impl Pool {
    /// Creates a new pool whose permanently pinned catalog namespaces are
    /// frozen from `initial_namespaces` exactly once at `RV_PLUGIN_LOAD`.
    pub(crate) fn new(clock: Arc<dyn Clock>, initial_namespaces: BTreeSet<String>) -> Self {
        let now = clock.now();
        let mut catalogs = BTreeMap::new();
        for (idx, namespace) in initial_namespaces.iter().enumerate() {
            catalogs.insert(
                CatalogKey::Pinned(namespace.clone()),
                CatalogSlot {
                    pinned: true,
                    owners: 0,
                    idle_since: Some(now),
                    last_used: idx as u64,
                    entry: None,
                },
            );
        }
        Self {
            clock,
            pinned_namespaces: initial_namespaces,
            reaper_wake: Arc::new(Notify::new()),
            inner: Mutex::new(PoolInner {
                next_owner: 1,
                next_gen: 1,
                next_lru: catalogs.len() as u64 + 1,
                owners: BTreeMap::new(),
                connections: BTreeMap::new(),
                catalogs,
                eras: BTreeMap::new(),
            }),
        }
    }

    pub(crate) fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    pub(crate) fn reaper_wake(&self) -> &Arc<Notify> {
        &self.reaper_wake
    }

    #[cfg(test)]
    pub(crate) fn is_pinned(&self, namespace: &str) -> bool {
        self.pinned_namespaces.contains(namespace)
    }

    fn catalog_key(&self, key: &ConnKey) -> CatalogKey {
        if self.pinned_namespaces.contains(&key.namespace) {
            CatalogKey::Pinned(key.namespace.clone())
        } else {
            CatalogKey::Dynamic {
                namespace: key.namespace.clone(),
                config_fp: key.fingerprint,
            }
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, PoolInner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Registers a new Host or Run owner.
    pub(crate) fn register_owner(&self, parent: Option<OwnerId>) -> OwnerId {
        let mut inner = self.lock();
        let id = OwnerId(inner.next_owner);
        inner.next_owner += 1;
        inner.owners.insert(
            id,
            OwnerRecord {
                parent,
                ..OwnerRecord::default()
            },
        );
        id
    }

    /// Releases every interest held by `owner` exactly once.
    pub(crate) fn release_owner(&self, owner: OwnerId) -> bool {
        let now = self.clock.now();
        let mut inner = self.lock();
        let Some(record) = inner.owners.remove(&owner) else {
            return false;
        };
        let mut wake = false;
        for key in record.interests.into_values() {
            wake |= self.dec_interest_locked(&mut inner, &key, now);
        }
        self.evict_excess_dynamic_locked(&mut inner);
        if wake {
            self.reaper_wake.notify_one();
        }
        wake
    }

    /// Applies a validated full interest set for `owner` if `seq >= last_seq`.
    /// Only additions, removals, and changed fingerprints touch reference counts.
    pub(crate) fn update_owner(
        &self,
        owner: OwnerId,
        seq: u64,
        desired: BTreeMap<String, ConnKey>,
    ) -> DeltaOutcome {
        let now = self.clock.now();
        let mut inner = self.lock();
        let (parent, previous) = {
            let Some(rec) = inner.owners.get_mut(&owner) else {
                return DeltaOutcome { stale: true };
            };
            if seq < rec.last_seq {
                return DeltaOutcome { stale: true };
            }
            rec.last_seq = seq;
            (rec.parent, rec.interests.clone())
        };

        let mut wake = false;
        let mut changed_namespaces: Vec<(String, Option<[u8; 32]>)> = Vec::new();
        for (ns, old_key) in &previous {
            match desired.get(ns) {
                Some(new_key) if new_key == old_key => {}
                Some(new_key) => {
                    wake |= self.dec_interest_locked(&mut inner, old_key, now);
                    changed_namespaces.push((ns.clone(), Some(new_key.fingerprint)));
                }
                None => {
                    wake |= self.dec_interest_locked(&mut inner, old_key, now);
                    changed_namespaces.push((ns.clone(), None));
                }
            }
        }
        for (ns, new_key) in &desired {
            match previous.get(ns) {
                Some(old_key) if old_key == new_key => {}
                Some(_) => {
                    self.inc_interest_locked(&mut inner, new_key);
                }
                None => {
                    self.inc_interest_locked(&mut inner, new_key);
                    changed_namespaces.push((ns.clone(), Some(new_key.fingerprint)));
                }
            }
        }

        if let Some(rec) = inner.owners.get_mut(&owner) {
            for (ns, next_fp) in &changed_namespaces {
                let prev_fp = rec.last_fp.get(ns).copied();
                if prev_fp != *next_fp {
                    if let Some(fp) = next_fp {
                        rec.last_fp.insert(ns.clone(), *fp);
                    } else {
                        rec.last_fp.remove(ns);
                    }
                    let slot = rec.ns_epoch.entry(ns.clone()).or_insert(0);
                    *slot += 1;
                }
            }
            rec.interests = desired;
        }
        // Rotating a namespace inside a Run also supersedes sibling routes on
        // the same Host attachment, while leaving other Hosts untouched.
        if let Some(parent_id) = parent
            && let Some(parent_rec) = inner.owners.get_mut(&parent_id)
        {
            for (ns, next_fp) in &changed_namespaces {
                let Some(fp) = next_fp else { continue };
                let prev_fp = parent_rec.last_fp.get(ns).copied();
                if prev_fp.is_some() && prev_fp != Some(*fp) {
                    parent_rec.last_fp.insert(ns.clone(), *fp);
                    let slot = parent_rec.ns_epoch.entry(ns.clone()).or_insert(0);
                    *slot += 1;
                } else if prev_fp.is_none() {
                    parent_rec.last_fp.insert(ns.clone(), *fp);
                }
            }
        }

        self.evict_excess_dynamic_locked(&mut inner);
        if wake {
            self.reaper_wake.notify_one();
        }
        DeltaOutcome { stale: false }
    }

    /// Returns the current `(host_epoch, run_epoch)` for `namespace`.
    pub(crate) fn epochs(&self, owner: OwnerId, namespace: &str) -> (u64, u64) {
        let inner = self.lock();
        let Some(rec) = inner.owners.get(&owner) else {
            return (0, 0);
        };
        let run_epoch = rec.ns_epoch.get(namespace).copied().unwrap_or(0);
        let host_epoch = rec
            .parent
            .and_then(|pid| inner.owners.get(&pid))
            .and_then(|prec| prec.ns_epoch.get(namespace).copied())
            .unwrap_or(0);
        (host_epoch, run_epoch)
    }

    /// Registers a live warm or newly opened connection entry with its task abort
    /// handle. Returns its monotonic generation.
    pub(crate) fn register_connection(&self, key: ConnKey, abort: Option<AbortHandle>) -> u64 {
        let now = self.clock.now();
        let mut inner = self.lock();
        if let Some(rec) = inner.connections.get_mut(&key)
            && !rec.retired
        {
            rec.abort = abort;
            return rec.generation;
        }
        let generation = inner.next_gen;
        inner.next_gen += 1;
        inner.connections.insert(
            key.clone(),
            ConnRecord {
                generation,
                owners: 0,
                active_ops: 0,
                idle_since: Some(now),
                retired: false,
                abort,
            },
        );
        let ckey = self.catalog_key(&key);
        let lru = inner.next_lru;
        inner.next_lru += 1;
        inner.catalogs.entry(ckey).or_insert(CatalogSlot {
            pinned: self.pinned_namespaces.contains(&key.namespace),
            owners: 0,
            idle_since: Some(now),
            last_used: lru,
            entry: None,
        });
        self.reaper_wake.notify_one();
        generation
    }

    /// Returns the live generation for `key` if not retired.
    pub(crate) fn live_generation(&self, key: &ConnKey) -> Option<u64> {
        let inner = self.lock();
        inner
            .connections
            .get(key)
            .filter(|rec| !rec.retired)
            .map(|rec| rec.generation)
    }

    /// Marks an in-flight operation active on `key` so idle shutdown waits for it.
    pub(crate) fn begin_op(&self, key: &ConnKey) -> Option<u64> {
        let mut inner = self.lock();
        let rec = inner.connections.get_mut(key)?;
        if rec.retired {
            return None;
        }
        rec.active_ops += 1;
        Some(rec.generation)
    }

    /// Ends one active operation, removing a retired entry once drained.
    pub(crate) fn end_op(&self, key: &ConnKey, generation: u64) {
        let mut inner = self.lock();
        let remove = if let Some(rec) = inner.connections.get_mut(key)
            && rec.generation == generation
        {
            rec.active_ops = rec.active_ops.saturating_sub(1);
            rec.retired && rec.active_ops == 0 && rec.owners == 0
        } else {
            false
        };
        if remove {
            inner.connections.remove(key);
        }
    }

    /// Stores a complete validated catalog listing, replacing pinned slots in place.
    pub(crate) fn store_catalog(&self, key: &ConnKey, catalog: RetainedCatalog) {
        let now = self.clock.now();
        let mut inner = self.lock();
        let lru = inner.next_lru;
        inner.next_lru += 1;
        let ckey = self.catalog_key(key);
        let pinned = self.pinned_namespaces.contains(&key.namespace);
        let slot = inner.catalogs.entry(ckey).or_insert(CatalogSlot {
            pinned,
            owners: 0,
            idle_since: Some(now),
            last_used: lru,
            entry: None,
        });
        slot.last_used = lru;
        slot.entry = Some(catalog);
        self.evict_excess_dynamic_locked(&mut inner);
    }

    /// Returns a matching fresh retained catalog for reuse without `tools/list`.
    pub(crate) fn take_fresh_catalog(
        &self,
        key: &ConnKey,
        destination_id: &str,
        protocol_version: &ProtocolVersion,
        list_changed_supported: bool,
        same_connection: bool,
    ) -> Option<RetainedCatalog> {
        let now = self.clock.now();
        let mut inner = self.lock();
        let lru = inner.next_lru;
        inner.next_lru += 1;
        let ckey = self.catalog_key(key);
        let slot = inner.catalogs.get_mut(&ckey)?;
        let entry = slot.entry.as_mut()?;
        if !entry.matches(
            destination_id,
            &key.fingerprint,
            protocol_version,
            list_changed_supported,
        ) {
            return None;
        }
        if !entry.freshness.is_fresh(now, same_connection) {
            return None;
        }
        entry.freshness.used = true;
        slot.last_used = lru;
        Some(entry.clone())
    }

    /// Marks the matching catalog invalid after a notification or subscription gap.
    pub(crate) fn mark_catalog_gap(&self, key: &ConnKey, gap: bool) {
        let mut inner = self.lock();
        let ckey = self.catalog_key(key);
        if let Some(entry) = inner.catalogs.get_mut(&ckey).and_then(|s| s.entry.as_mut()) {
            if gap {
                entry.freshness.saw_subscription_gap = true;
            } else {
                entry.freshness.invalidated = true;
            }
        }
    }

    /// Remembers the negotiated protocol era for `era_key`.
    pub(crate) fn set_era(&self, era_key: String, era: Era) {
        self.lock().eras.insert(era_key, era);
    }

    /// Clears a remembered protocol era so the next handshake probes again.
    pub(crate) fn clear_era(&self, era_key: &str) {
        self.lock().eras.remove(era_key);
    }

    /// Returns the remembered protocol era for `era_key`, if known.
    pub(crate) fn era(&self, era_key: &str) -> Option<Era> {
        self.lock().eras.get(era_key).copied()
    }

    /// Advances idle shutdowns and dynamic catalog evictions due at `now`.
    /// Returns the next monotonic wake deadline and aborted task handles to
    /// drop outside the lock.
    pub(crate) fn reap_due(&self) -> (Option<Duration>, Vec<AbortHandle>) {
        let now = self.clock.now();
        let mut inner = self.lock();
        let mut aborts = Vec::new();
        let mut next: Option<Duration> = None;

        let mut remove_conns = Vec::new();
        let mut mark_gaps = Vec::new();
        for (key, rec) in &mut inner.connections {
            if rec.owners > 0 {
                continue;
            }
            let Some(idle_since) = rec.idle_since else {
                continue;
            };
            let deadline = idle_since + CONNECTION_GRACE;
            if now >= deadline {
                if !rec.retired {
                    rec.retired = true;
                    if let Some(handle) = rec.abort.take() {
                        aborts.push(handle);
                    }
                    mark_gaps.push(key.clone());
                }
                if rec.active_ops == 0 {
                    remove_conns.push(key.clone());
                }
            } else {
                next = Some(next.map_or(deadline, |cur| cur.min(deadline)));
            }
        }
        for key in mark_gaps {
            // If the server advertises change notifications (or is legacy),
            // silence during disconnect cannot confirm freshness. TTL-only
            // modern servers remain reusable.
            let ckey = self.catalog_key(&key);
            if let Some(entry) = inner.catalogs.get_mut(&ckey).and_then(|s| s.entry.as_mut())
                && (entry.freshness.list_changed_supported || entry.freshness.is_legacy)
            {
                entry.freshness.saw_subscription_gap = true;
            }
        }
        for key in remove_conns {
            inner.connections.remove(&key);
        }

        let mut remove_cats = Vec::new();
        for (ckey, slot) in &inner.catalogs {
            if slot.pinned || slot.owners > 0 {
                continue;
            }
            let Some(idle_since) = slot.idle_since else {
                continue;
            };
            let deadline = idle_since + CATALOG_GRACE;
            if now >= deadline {
                remove_cats.push(ckey.clone());
            } else {
                next = Some(next.map_or(deadline, |cur| cur.min(deadline)));
            }
        }
        for ckey in remove_cats {
            inner.catalogs.remove(&ckey);
        }
        (next, aborts)
    }

    /// Aborts every remaining connection on Plugin unload.
    pub(crate) fn abort_all(&self) -> Vec<AbortHandle> {
        let mut inner = self.lock();
        let mut aborts = Vec::new();
        for rec in inner.connections.values_mut() {
            rec.retired = true;
            if let Some(handle) = rec.abort.take() {
                aborts.push(handle);
            }
        }
        aborts
    }

    #[cfg(test)]
    pub(crate) fn snapshot_counts(&self) -> (usize, usize, usize) {
        let inner = self.lock();
        let live_conns = inner.connections.values().filter(|r| !r.retired).count();
        let pinned = inner.catalogs.values().filter(|s| s.pinned).count();
        let dynamic = inner.catalogs.values().filter(|s| !s.pinned).count();
        (live_conns, pinned, dynamic)
    }

    fn inc_interest_locked(&self, inner: &mut PoolInner, key: &ConnKey) {
        if let Some(rec) = inner.connections.get_mut(key) {
            rec.owners += 1;
            rec.idle_since = None;
        }
        let ckey = self.catalog_key(key);
        let lru = inner.next_lru;
        inner.next_lru += 1;
        let pinned = self.pinned_namespaces.contains(&key.namespace);
        let slot = inner.catalogs.entry(ckey).or_insert(CatalogSlot {
            pinned,
            owners: 0,
            idle_since: None,
            last_used: lru,
            entry: None,
        });
        slot.owners += 1;
        slot.idle_since = None;
        slot.last_used = lru;
    }

    fn dec_interest_locked(&self, inner: &mut PoolInner, key: &ConnKey, now: Duration) -> bool {
        let mut wake = false;
        if let Some(rec) = inner.connections.get_mut(key) {
            rec.owners = rec.owners.saturating_sub(1);
            if rec.owners == 0 {
                rec.idle_since = Some(now);
                wake = true;
            }
        }
        let ckey = self.catalog_key(key);
        if let Some(slot) = inner.catalogs.get_mut(&ckey) {
            slot.owners = slot.owners.saturating_sub(1);
            if slot.owners == 0 {
                slot.idle_since = Some(now);
                if !slot.pinned {
                    wake = true;
                }
            }
        }
        wake
    }

    fn evict_excess_dynamic_locked(&self, inner: &mut PoolInner) {
        let mut idle: Vec<(u64, usize, CatalogKey)> = inner
            .catalogs
            .iter()
            .filter(|(_, s)| !s.pinned && s.owners == 0)
            .map(|(k, s)| {
                (
                    s.last_used,
                    s.entry.as_ref().map_or(0, |e| e.approx_bytes),
                    k.clone(),
                )
            })
            .collect();
        let mut count = idle.len();
        let mut bytes: usize = idle.iter().map(|(_, b, _)| *b).sum();
        if count <= MAX_IDLE_DYNAMIC_CATALOGS && bytes <= MAX_IDLE_DYNAMIC_BYTES {
            return;
        }
        idle.sort_unstable_by_key(|(lru, _, _)| *lru);
        for (_, size, key) in idle {
            if count <= MAX_IDLE_DYNAMIC_CATALOGS && bytes <= MAX_IDLE_DYNAMIC_BYTES {
                break;
            }
            inner.catalogs.remove(&key);
            count -= 1;
            bytes = bytes.saturating_sub(size);
        }
    }
}

#[cfg(test)]
pub(crate) struct FakeClock {
    now: Mutex<Duration>,
}

#[cfg(test)]
impl FakeClock {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            now: Mutex::new(Duration::ZERO),
        })
    }

    pub(crate) fn advance(&self, delta: Duration) {
        *self.now.lock().unwrap_or_else(PoisonError::into_inner) += delta;
    }
}

#[cfg(test)]
impl Clock for FakeClock {
    fn now(&self) -> Duration {
        *self.now.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(ns: &str, byte: u8) -> ConnKey {
        ConnKey {
            namespace: ns.to_owned(),
            fingerprint: [byte; 32],
        }
    }

    fn catalog(
        dest: &str,
        fp: u8,
        ttl: Option<Duration>,
        scope: CacheScope,
        list_changed: bool,
        legacy: bool,
        now: Duration,
    ) -> RetainedCatalog {
        RetainedCatalog {
            destination_id: dest.to_owned(),
            config_fp: [fp; 32],
            protocol_version: if legacy {
                ProtocolVersion::V_2025_11_25
            } else {
                ProtocolVersion::V_2026_07_28
            },
            cache_scope: scope,
            tools: BTreeMap::new(),
            freshness: CatalogFreshness {
                expires_at: ttl.map(|d| now + d),
                single_use: !legacy && ttl.is_none(),
                used: false,
                invalidated: false,
                saw_subscription_gap: false,
                is_legacy: legacy,
                list_changed_supported: list_changed,
            },
            approx_bytes: 1024,
        }
    }

    #[test]
    fn grace_periods_30_90_200_and_pinned_vs_dynamic_churn() {
        let clock = FakeClock::new();
        let pinned = ["a", "b", "c"].into_iter().map(str::to_owned).collect();
        let pool = Pool::new(clock.clone(), pinned);

        let a = key("a", 1);
        let d = key("dyn", 9);
        pool.register_connection(a.clone(), None);
        pool.store_catalog(
            &a,
            catalog(
                "dest-a",
                1,
                Some(Duration::from_secs(300)),
                CacheScope::Private,
                false,
                false,
                clock.now(),
            ),
        );
        // At 30s, warm unowned connection and fresh catalog are both still live.
        clock.advance(Duration::from_secs(30));
        let _ = pool.reap_due();
        assert!(pool.live_generation(&a).is_some());
        assert!(
            pool.take_fresh_catalog(&a, "dest-a", &ProtocolVersion::V_2026_07_28, false, false,)
                .is_some()
        );

        // At 90s, connection closed at 60s, while fresh 5-minute TTL-only catalog survives.
        clock.advance(Duration::from_secs(60));
        let _ = pool.reap_due();
        assert!(pool.live_generation(&a).is_none());
        assert!(
            pool.take_fresh_catalog(&a, "dest-a", &ProtocolVersion::V_2026_07_28, false, false,)
                .is_some()
        );

        // Add and release thousands of dynamic servers; idle bound holds during burst,
        // and only the three pinned slots remain after 180s.
        let owner = pool.register_owner(None);
        for i in 0..2_000_u32 {
            let ns = format!("tmp-{i}");
            let mut fp = [0_u8; 32];
            fp[..4].copy_from_slice(&i.to_le_bytes());
            let ck = ConnKey {
                namespace: ns.clone(),
                fingerprint: fp,
            };
            pool.register_connection(ck.clone(), None);
            pool.store_catalog(
                &ck,
                catalog(
                    &format!("dest-{i}"),
                    (i & 0xff) as u8,
                    Some(Duration::from_secs(300)),
                    CacheScope::Public,
                    false,
                    false,
                    clock.now(),
                ),
            );
            pool.update_owner(owner, u64::from(i) + 1, BTreeMap::from([(ns, ck)]));
            let (_, _, dyn_count) = pool.snapshot_counts();
            assert!(dyn_count <= MAX_IDLE_DYNAMIC_CATALOGS + 1);
        }
        pool.update_owner(
            owner,
            2_001,
            BTreeMap::from([("dyn".to_owned(), d.clone())]),
        );
        pool.store_catalog(
            &d,
            catalog(
                "dest-d",
                9,
                Some(Duration::from_secs(300)),
                CacheScope::Private,
                false,
                false,
                clock.now(),
            ),
        );
        pool.release_owner(owner);
        clock.advance(Duration::from_secs(200));
        let _ = pool.reap_due();
        assert_eq!(pool.snapshot_counts(), (0, 3, 0));
    }

    #[test]
    fn empty_load_pins_zero_slots_and_private_catalog_never_crosses_credentials() {
        let clock = FakeClock::new();
        let pool = Pool::new(clock.clone(), BTreeSet::new());
        let k1 = key("demo", 1);
        let k2 = key("demo", 2);
        pool.store_catalog(
            &k1,
            catalog(
                "dest",
                1,
                Some(Duration::from_secs(300)),
                CacheScope::Private,
                false,
                false,
                clock.now(),
            ),
        );
        assert!(
            pool.take_fresh_catalog(&k2, "dest", &ProtocolVersion::V_2026_07_28, false, false,)
                .is_none()
        );
        clock.advance(CATALOG_GRACE);
        let _ = pool.reap_due();
        assert_eq!(pool.snapshot_counts(), (0, 0, 0));
    }

    #[test]
    fn host_epochs_isolate_distinct_hosts_and_reject_revert_on_same_host() {
        let clock = FakeClock::new();
        let pool = Pool::new(clock, BTreeSet::new());
        let host_a = pool.register_owner(None);
        let run_a1 = pool.register_owner(Some(host_a));
        let run_a2 = pool.register_owner(Some(host_a));
        let host_b = pool.register_owner(None);

        pool.update_owner(host_a, 1, BTreeMap::from([("demo".into(), key("demo", 1))]));
        pool.update_owner(run_a1, 1, BTreeMap::from([("demo".into(), key("demo", 1))]));
        let ep_a1 = pool.epochs(run_a1, "demo");
        pool.update_owner(host_b, 1, BTreeMap::from([("demo".into(), key("demo", 2))]));
        assert_eq!(pool.epochs(run_a1, "demo"), ep_a1);

        // Rotate demo on run_a2 to fp=2 and back to fp=1; run_a1's old epoch is superseded.
        pool.update_owner(run_a2, 1, BTreeMap::from([("demo".into(), key("demo", 2))]));
        pool.update_owner(run_a2, 2, BTreeMap::from([("demo".into(), key("demo", 1))]));
        assert_ne!(pool.epochs(run_a1, "demo"), ep_a1);
    }

    #[test]
    fn subscription_server_marks_gap_on_idle_disconnect_and_stale_updates_are_ignored() {
        let clock = FakeClock::new();
        let pool = Pool::new(clock.clone(), BTreeSet::from(["sub".into()]));
        let k = key("sub", 1);
        pool.register_connection(k.clone(), None);
        pool.store_catalog(
            &k,
            catalog(
                "dest-sub",
                1,
                Some(Duration::from_secs(300)),
                CacheScope::Public,
                true,
                false,
                clock.now(),
            ),
        );
        clock.advance(CONNECTION_GRACE);
        let _ = pool.reap_due();
        assert!(
            pool.take_fresh_catalog(&k, "dest-sub", &ProtocolVersion::V_2026_07_28, true, false,)
                .is_none()
        );
        let owner = pool.register_owner(None);
        pool.update_owner(owner, 5, BTreeMap::from([("sub".into(), k.clone())]));
        assert!(pool.update_owner(owner, 4, BTreeMap::new()).stale);
        pool.release_owner(owner);
    }
}
