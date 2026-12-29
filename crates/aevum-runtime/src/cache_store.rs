use std::collections::{BTreeMap, HashMap, VecDeque};

use serde::{Deserialize, Serialize};

use crate::{AudioBlock, BufferView, EvaluationCacheKey, GeometryBuffer, ImageFrame, MediaValue};

pub type CachedKernelOutputs = BTreeMap<String, Vec<MediaValue>>;

// Bounds per-entry metadata even when a graph emits many empty or zero-byte values.
const MAX_CACHED_OUTPUT_ITEMS: usize = 4_096;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvaluationCacheLimits {
    pub max_entries: usize,
    pub max_retained_bytes: u64,
}

impl Default for EvaluationCacheLimits {
    fn default() -> Self {
        Self {
            max_entries: 512,
            max_retained_bytes: 512 * 1024 * 1024,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EvaluationCacheStats {
    pub hits: u64,
    pub misses: u64,
    pub insertions: u64,
    pub evictions: u64,
    pub rejected_insertions: u64,
    pub entries: usize,
    pub retained_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheInsertOutcome {
    Inserted,
    AlreadyPresent,
    CapacityRejected,
    OpaqueBackendResource,
    ItemLimitExceeded,
    AccountingOverflow,
}

#[derive(Debug)]
struct CacheEntry {
    outputs: CachedKernelOutputs,
    allocations: Vec<(usize, u64)>,
    owned_bytes: u64,
}

#[derive(Debug, Clone, Copy)]
struct BackingReference {
    byte_len: u64,
    entries: usize,
}

#[derive(Default)]
pub(crate) struct OutputInventory {
    pub(crate) allocations: BTreeMap<usize, u64>,
    // Retained-output reservations keep CPU backing allocations alive until their accounting entry
    // is removed, preventing pointer reuse while the identity is still indexed.
    pub(crate) backing_handles: Vec<BufferView>,
    pub(crate) owned_bytes: u64,
    pub(crate) minimum_owned_bytes: u64,
    pub(crate) logical_view_bytes: u64,
    pub(crate) item_count: usize,
    pub(crate) skip_opaque: bool,
}

impl OutputInventory {
    fn add_item(&mut self) -> Result<(), InventoryError> {
        self.item_count = self
            .item_count
            .checked_add(1)
            .ok_or(InventoryError::AccountingOverflow)?;
        if self.item_count > MAX_CACHED_OUTPUT_ITEMS {
            return Err(InventoryError::ItemLimitExceeded);
        }
        Ok(())
    }

    fn add_string(&mut self, value: &String) -> Result<(), InventoryError> {
        let capacity =
            u64::try_from(value.capacity()).map_err(|_| InventoryError::AccountingOverflow)?;
        self.owned_bytes = self
            .owned_bytes
            .checked_add(capacity)
            .ok_or(InventoryError::AccountingOverflow)?;
        let minimum = u64::try_from(value.len()).map_err(|_| InventoryError::AccountingOverflow)?;
        self.minimum_owned_bytes = self
            .minimum_owned_bytes
            .checked_add(minimum)
            .ok_or(InventoryError::AccountingOverflow)?;
        Ok(())
    }

    fn add_view(&mut self, view: &BufferView) -> Result<(), InventoryError> {
        self.add_item()?;
        if view.backend_id().is_some() {
            return if self.skip_opaque {
                Ok(())
            } else {
                Err(InventoryError::OpaqueBackendResource)
            };
        }
        self.logical_view_bytes = self
            .logical_view_bytes
            .checked_add(view.byte_len())
            .ok_or(InventoryError::AccountingOverflow)?;
        if let Some((identity, byte_len)) = view.cpu_backing_identity() {
            match self.allocations.get(&identity) {
                Some(previous) if *previous != byte_len => {
                    return Err(InventoryError::AccountingOverflow);
                }
                Some(_) => {}
                None => {
                    self.allocations.insert(identity, byte_len);
                    if self.skip_opaque {
                        self.backing_handles.push(view.clone());
                    }
                }
            }
        }
        Ok(())
    }

    fn add_image(&mut self, image: &ImageFrame) -> Result<(), InventoryError> {
        for plane in image.planes() {
            self.add_view(&plane.buffer)?;
        }
        Ok(())
    }

    fn add_audio(&mut self, audio: &AudioBlock) -> Result<(), InventoryError> {
        for plane in audio.planes() {
            self.add_view(plane)?;
        }
        Ok(())
    }

    fn add_geometry(&mut self, geometry: &GeometryBuffer) -> Result<(), InventoryError> {
        for attribute in geometry.attributes() {
            self.add_view(&attribute.buffer)?;
            if let crate::AttributeSemantic::Custom(name) = &attribute.semantic {
                self.add_string(name)?;
            }
        }
        if let Some(indices) = geometry.indices() {
            self.add_view(&indices.buffer)?;
        }
        Ok(())
    }

    fn add_value(&mut self, value: &MediaValue) -> Result<(), InventoryError> {
        self.add_item()?;
        match value {
            MediaValue::Image(image) | MediaValue::Mask(image) => self.add_image(image)?,
            MediaValue::VideoFrame(frame) => self.add_image(&frame.image)?,
            MediaValue::AudioBlock(audio) => self.add_audio(audio)?,
            MediaValue::Geometry(geometry) => self.add_geometry(geometry)?,
            MediaValue::VectorScene(scene) => self.add_view(&scene.commands)?,
            MediaValue::Text(text) => {
                self.add_string(text)?;
            }
            MediaValue::Event(buffer) => self.add_view(buffer)?,
            MediaValue::Custom(payload) => {
                self.add_string(&payload.type_id)?;
                self.add_view(&payload.buffer)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InventoryError {
    OpaqueBackendResource,
    ItemLimitExceeded,
    AccountingOverflow,
}

fn inventory_outputs(outputs: &CachedKernelOutputs) -> Result<OutputInventory, InventoryError> {
    let mut inventory = OutputInventory::default();
    for (port_id, values) in outputs {
        inventory.add_item()?;
        inventory.add_string(port_id)?;
        for value in values {
            inventory.add_value(value)?;
        }
    }
    Ok(inventory)
}

pub(crate) fn inventory_retained_outputs(
    outputs: &CachedKernelOutputs,
) -> Result<OutputInventory, InventoryError> {
    let mut inventory = OutputInventory {
        skip_opaque: true,
        ..OutputInventory::default()
    };
    for (port_id, values) in outputs {
        inventory.add_item()?;
        inventory.add_string(port_id)?;
        for value in values {
            inventory.add_value(value)?;
        }
    }
    Ok(inventory)
}

pub struct EvaluationCacheStore {
    limits: EvaluationCacheLimits,
    entries: HashMap<EvaluationCacheKey, CacheEntry>,
    fifo: VecDeque<EvaluationCacheKey>,
    backing_references: HashMap<usize, BackingReference>,
    retained_bytes: u64,
    stats: EvaluationCacheStats,
}

impl EvaluationCacheStore {
    pub fn new(limits: EvaluationCacheLimits) -> Self {
        Self {
            limits,
            entries: HashMap::new(),
            fifo: VecDeque::new(),
            backing_references: HashMap::new(),
            retained_bytes: 0,
            stats: EvaluationCacheStats::default(),
        }
    }

    pub fn limits(&self) -> EvaluationCacheLimits {
        self.limits
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn contains(&self, key: &EvaluationCacheKey) -> bool {
        self.entries.contains_key(key)
    }

    /// Looks up an entry without changing FIFO age.
    pub fn get(&mut self, key: &EvaluationCacheKey) -> Option<CachedKernelOutputs> {
        match self.entries.get(key) {
            Some(entry) => {
                self.stats.hits = self.stats.hits.saturating_add(1);
                Some(entry.outputs.clone())
            }
            None => {
                self.stats.misses = self.stats.misses.saturating_add(1);
                None
            }
        }
    }

    /// Inserts validated outputs. Rejection is deliberately non-fatal to the caller's execution.
    ///
    /// A duplicate key is a stable no-op and does not refresh FIFO age.
    pub fn insert(
        &mut self,
        key: EvaluationCacheKey,
        outputs: &CachedKernelOutputs,
    ) -> CacheInsertOutcome {
        if self.entries.contains_key(&key) {
            return CacheInsertOutcome::AlreadyPresent;
        }

        // Reject oversized or opaque output structures before cloning their metadata.
        let preflight = match inventory_outputs(outputs) {
            Ok(inventory) => inventory,
            Err(error) => {
                return self.reject(match error {
                    InventoryError::OpaqueBackendResource => {
                        CacheInsertOutcome::OpaqueBackendResource
                    }
                    InventoryError::ItemLimitExceeded => CacheInsertOutcome::ItemLimitExceeded,
                    InventoryError::AccountingOverflow => CacheInsertOutcome::AccountingOverflow,
                });
            }
        };
        if self.limits.max_entries == 0
            || preflight.minimum_owned_bytes > self.limits.max_retained_bytes
        {
            return self.reject(CacheInsertOutcome::CapacityRejected);
        }

        // Clone only after the bounded preflight; measure the actual owned capacities retained.
        let retained_outputs = outputs.clone();
        let inventory = match inventory_outputs(&retained_outputs) {
            Ok(inventory) => inventory,
            Err(error) => {
                return self.reject(match error {
                    InventoryError::OpaqueBackendResource => {
                        CacheInsertOutcome::OpaqueBackendResource
                    }
                    InventoryError::ItemLimitExceeded => CacheInsertOutcome::ItemLimitExceeded,
                    InventoryError::AccountingOverflow => CacheInsertOutcome::AccountingOverflow,
                });
            }
        };

        let allocations = inventory.allocations.into_iter().collect::<Vec<_>>();
        if self.limits.max_entries == 0 || inventory.owned_bytes > self.limits.max_retained_bytes {
            return self.reject(CacheInsertOutcome::CapacityRejected);
        }

        let evictions = match self.plan_evictions(&allocations, inventory.owned_bytes) {
            None => return self.reject(CacheInsertOutcome::AccountingOverflow),
            Some(None) => return self.reject(CacheInsertOutcome::CapacityRejected),
            Some(Some(evictions)) => evictions,
        };

        for _ in 0..evictions {
            self.evict_oldest();
        }

        for (identity, byte_len) in &allocations {
            match self.backing_references.entry(*identity) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    let reference = entry.get_mut();
                    debug_assert_eq!(reference.byte_len, *byte_len);
                    reference.entries = reference
                        .entries
                        .checked_add(1)
                        .expect("preflighted backing reference increment");
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(BackingReference {
                        byte_len: *byte_len,
                        entries: 1,
                    });
                    self.retained_bytes = self
                        .retained_bytes
                        .checked_add(*byte_len)
                        .expect("preflighted retained-byte addition");
                }
            }
        }
        self.retained_bytes = self
            .retained_bytes
            .checked_add(inventory.owned_bytes)
            .expect("preflighted owned-byte addition");
        self.entries.insert(
            key.clone(),
            CacheEntry {
                outputs: retained_outputs,
                allocations,
                owned_bytes: inventory.owned_bytes,
            },
        );
        self.fifo.push_back(key);
        self.stats.insertions = self.stats.insertions.saturating_add(1);
        self.refresh_stats();
        CacheInsertOutcome::Inserted
    }

    /// Removes an entry without counting it as an eviction.
    pub fn remove(&mut self, key: &EvaluationCacheKey) -> bool {
        if !self.entries.contains_key(key) {
            return false;
        }
        self.fifo.retain(|queued| queued != key);
        self.remove_entry(key, false);
        self.refresh_stats();
        true
    }

    pub fn clear(&mut self) {
        self.entries.clear();
        self.fifo.clear();
        self.backing_references.clear();
        self.retained_bytes = 0;
        self.refresh_stats();
    }

    pub fn stats(&self) -> EvaluationCacheStats {
        let mut stats = self.stats;
        stats.entries = self.entries.len();
        stats.retained_bytes = self.retained_bytes;
        stats
    }

    fn reject(&mut self, outcome: CacheInsertOutcome) -> CacheInsertOutcome {
        self.stats.rejected_insertions = self.stats.rejected_insertions.saturating_add(1);
        outcome
    }

    /// Returns Some(Some(n)) for a valid plan, Some(None) when no eviction plan can fit,
    /// and None only when accounting arithmetic is inconsistent or overflows.
    fn plan_evictions(
        &self,
        candidate_allocations: &[(usize, u64)],
        candidate_owned_bytes: u64,
    ) -> Option<Option<usize>> {
        let mut references = self.backing_references.clone();
        let mut retained = self.retained_bytes;
        let mut remaining_entries = self.entries.len();
        let mut evictions = 0usize;

        loop {
            for (identity, byte_len) in candidate_allocations {
                if let Some(reference) = references.get(identity) {
                    if reference.byte_len != *byte_len || reference.entries == usize::MAX {
                        return None;
                    }
                }
            }
            let new_backing_bytes = candidate_allocations
                .iter()
                .filter(|(identity, _)| !references.contains_key(identity))
                .try_fold(0u64, |total, (_, bytes)| total.checked_add(*bytes))?;
            let projected_bytes = retained
                .checked_add(candidate_owned_bytes)?
                .checked_add(new_backing_bytes)?;
            if remaining_entries < self.limits.max_entries
                && projected_bytes <= self.limits.max_retained_bytes
            {
                return Some(Some(evictions));
            }
            if evictions >= self.fifo.len() {
                return Some(None);
            }

            let key = self.fifo.get(evictions)?;
            let entry = self.entries.get(key)?;
            retained = retained.checked_sub(entry.owned_bytes)?;
            for (identity, byte_len) in &entry.allocations {
                let remove_reference = {
                    let reference = references.get_mut(identity)?;
                    if reference.byte_len != *byte_len || reference.entries == 0 {
                        return None;
                    }
                    reference.entries -= 1;
                    reference.entries == 0
                };
                if remove_reference {
                    let reference = references.remove(identity)?;
                    retained = retained.checked_sub(reference.byte_len)?;
                }
            }
            remaining_entries -= 1;
            evictions += 1;
        }
    }

    fn evict_oldest(&mut self) {
        let key = self.fifo.pop_front().expect("eviction plan has an entry");
        self.remove_entry(&key, true);
    }

    fn remove_entry(&mut self, key: &EvaluationCacheKey, eviction: bool) {
        let entry = self.entries.remove(key).expect("FIFO key must exist");
        self.retained_bytes = self
            .retained_bytes
            .checked_sub(entry.owned_bytes)
            .expect("owned-byte accounting must balance");
        for (identity, byte_len) in entry.allocations {
            let remove_reference = {
                let reference = self
                    .backing_references
                    .get_mut(&identity)
                    .expect("entry backing allocation must be indexed");
                debug_assert_eq!(reference.byte_len, byte_len);
                reference.entries -= 1;
                reference.entries == 0
            };
            if remove_reference {
                self.backing_references.remove(&identity);
                self.retained_bytes = self
                    .retained_bytes
                    .checked_sub(byte_len)
                    .expect("backing-byte accounting must balance");
            }
        }
        if eviction {
            self.stats.evictions = self.stats.evictions.saturating_add(1);
        }
    }

    fn refresh_stats(&mut self) {
        self.stats.entries = self.entries.len();
        self.stats.retained_bytes = self.retained_bytes;
    }
}

impl Default for EvaluationCacheStore {
    fn default() -> Self {
        Self::new(EvaluationCacheLimits::default())
    }
}

#[cfg(test)]
mod tests {
    use std::{
        any::Any,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use aevum_core::{ExecutionSemantics, Rational, TemporalWindow};
    use serde_json::Map;

    use super::*;
    use crate::{
        BackendResource, BackendResourceFuture, Buffer, BufferError, CancellationToken,
        EvaluationCacheIdentityInput, EvaluationRequest, KernelCachePolicy, KernelDescriptor,
        KernelDeterminism, KernelKey, MediaTime,
    };

    fn key(node_id: &str) -> EvaluationCacheKey {
        let descriptor = KernelDescriptor {
            key: KernelKey {
                node_kind: "test.cache".to_owned(),
                node_definition_version: 1,
            },
            implementation_id: "test.cache.cpu".to_owned(),
            implementation_version: 1,
            backend_id: "cpu.test".to_owned(),
            capabilities: Vec::new(),
            request_kinds: std::collections::BTreeSet::from([crate::EvaluationRequestKind::At]),
            determinism: KernelDeterminism::Deterministic,
        };
        let request = EvaluationRequest::At {
            time: MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        };
        EvaluationCacheKey::try_build(EvaluationCacheIdentityInput {
            node_id,
            descriptor: &descriptor,
            cache_policy: KernelCachePolicy::Pure,
            execution: &ExecutionSemantics::Stateless,
            parameters: &Map::new(),
            request: &request,
            temporal_window: TemporalWindow::default(),
            project_timebase: &Rational {
                numerator: 30,
                denominator: 1,
            },
            inputs: &BTreeMap::new(),
            provenance: &BTreeMap::new(),
        })
        .unwrap()
    }

    fn text_output(value: &str) -> CachedKernelOutputs {
        BTreeMap::from([("value".to_owned(), vec![MediaValue::Text(value.to_owned())])])
    }

    fn event_output(view: BufferView) -> CachedKernelOutputs {
        BTreeMap::from([("event".to_owned(), vec![MediaValue::Event(view)])])
    }

    #[test]
    fn shared_backing_allocations_are_counted_once_across_views_and_entries() {
        let mut store = EvaluationCacheStore::new(EvaluationCacheLimits {
            max_entries: 4,
            max_retained_bytes: 64,
        });
        let buffer = Buffer::from_cpu(Arc::<[u8]>::from(vec![1, 2, 3, 4, 5, 6, 7, 8]));
        let first_view = buffer.view(0, 4).unwrap();
        let second_view = buffer.view(4, 4).unwrap();
        let first = BTreeMap::from([(
            "events".to_owned(),
            vec![
                MediaValue::Event(first_view.clone()),
                MediaValue::Event(second_view.clone()),
            ],
        )]);

        assert_eq!(
            store.insert(key("first"), &first),
            CacheInsertOutcome::Inserted
        );
        assert_eq!(store.stats().retained_bytes, 14);
        assert_eq!(
            store.insert(key("second"), &event_output(second_view)),
            CacheInsertOutcome::Inserted
        );
        assert_eq!(store.stats().retained_bytes, 19);

        assert!(store.remove(&key("first")));
        assert_eq!(store.stats().retained_bytes, 13);
        assert!(store.remove(&key("second")));
        assert_eq!(store.stats().retained_bytes, 0);
        assert_eq!(store.len(), 0);
    }

    #[test]
    fn candidate_keeps_a_shared_allocation_alive_when_its_oldest_owner_is_evicted() {
        let mut store = EvaluationCacheStore::new(EvaluationCacheLimits {
            max_entries: 1,
            max_retained_bytes: 13,
        });
        let buffer = Buffer::from_cpu(Arc::<[u8]>::from(vec![1, 2, 3, 4, 5, 6, 7, 8]));
        let first = event_output(buffer.view(0, 4).unwrap());
        let second = event_output(buffer.view(4, 4).unwrap());
        assert_eq!(
            store.insert(key("first"), &first),
            CacheInsertOutcome::Inserted
        );
        assert_eq!(store.stats().retained_bytes, 13);
        assert_eq!(
            store.insert(key("second"), &second),
            CacheInsertOutcome::Inserted
        );
        assert_eq!(store.stats().evictions, 1);
        assert_eq!(store.stats().entries, 1);
        assert_eq!(store.stats().retained_bytes, 13);
    }

    #[test]
    fn fifo_eviction_is_not_refreshed_by_lookup() {
        let mut store = EvaluationCacheStore::new(EvaluationCacheLimits {
            max_entries: 2,
            max_retained_bytes: 64,
        });
        let first = key("first");
        let second = key("second");
        let third = key("third");
        assert_eq!(
            store.insert(first.clone(), &text_output("one")),
            CacheInsertOutcome::Inserted
        );
        assert_eq!(
            store.insert(second.clone(), &text_output("two")),
            CacheInsertOutcome::Inserted
        );
        assert!(store.get(&first).is_some());
        assert_eq!(
            store.insert(third.clone(), &text_output("three")),
            CacheInsertOutcome::Inserted
        );
        assert!(!store.contains(&first));
        assert!(store.contains(&second));
        assert!(store.contains(&third));
        assert_eq!(store.stats().evictions, 1);
        assert_eq!(store.stats().hits, 1);
        assert_eq!(store.stats().misses, 0);
    }

    #[test]
    fn oversized_insert_does_not_evict_existing_entries() {
        let mut store = EvaluationCacheStore::new(EvaluationCacheLimits {
            max_entries: 2,
            max_retained_bytes: 10,
        });
        let existing = key("existing");
        assert_eq!(
            store.insert(existing.clone(), &text_output("a")),
            CacheInsertOutcome::Inserted
        );
        assert_eq!(
            store.insert(key("oversized"), &text_output("oversized")),
            CacheInsertOutcome::CapacityRejected
        );
        assert!(store.contains(&existing));
        assert_eq!(store.stats().entries, 1);
        assert_eq!(store.stats().retained_bytes, 6);
        assert_eq!(store.stats().rejected_insertions, 1);
    }

    #[test]
    fn duplicate_key_is_a_no_op_and_preserves_original_value() {
        let mut store = EvaluationCacheStore::default();
        let key = key("same");
        assert_eq!(
            store.insert(key.clone(), &text_output("original")),
            CacheInsertOutcome::Inserted
        );
        assert_eq!(
            store.insert(key.clone(), &text_output("replacement")),
            CacheInsertOutcome::AlreadyPresent
        );
        let outputs = store.get(&key).unwrap();
        let [MediaValue::Text(value)] = outputs.get("value").unwrap().as_slice() else {
            panic!("cached text output expected");
        };
        assert_eq!(value, "original");
        assert_eq!(store.stats().insertions, 1);
    }

    #[test]
    fn zero_length_cpu_buffers_are_cacheable_without_backing_bytes() {
        let buffer = Buffer::from_cpu(Arc::<[u8]>::from(Vec::<u8>::new()));
        let view = buffer.view(0, 0).unwrap();
        let mut store = EvaluationCacheStore::default();
        assert_eq!(
            store.insert(key("empty"), &event_output(view)),
            CacheInsertOutcome::Inserted
        );
        assert_eq!(store.stats().retained_bytes, 5);
        assert!(store.get(&key("empty")).is_some());
    }

    #[derive(Debug)]
    struct OpaqueResource {
        waits: AtomicUsize,
    }

    impl BackendResource for OpaqueResource {
        fn backend_id(&self) -> &str {
            "gpu.test"
        }

        fn byte_len(&self) -> u64 {
            16
        }

        fn is_ready(&self) -> bool {
            false
        }

        fn wait_ready<'a>(&'a self, _cancellation: CancellationToken) -> BackendResourceFuture<'a> {
            self.waits.fetch_add(1, Ordering::Relaxed);
            Box::pin(std::future::pending::<Result<(), BufferError>>())
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    #[test]
    fn opaque_backend_outputs_are_rejected_without_waiting_or_mutating_store() {
        let resource = Arc::new(OpaqueResource {
            waits: AtomicUsize::new(0),
        });
        let buffer = Buffer::from_backend(resource.clone());
        let view = buffer.view(0, 16).unwrap();
        let mut store = EvaluationCacheStore::default();
        assert_eq!(
            store.insert(key("opaque"), &event_output(view)),
            CacheInsertOutcome::OpaqueBackendResource
        );
        assert_eq!(resource.waits.load(Ordering::Relaxed), 0);
        assert!(store.is_empty());
        assert_eq!(store.stats().retained_bytes, 0);
    }

    #[test]
    fn clear_releases_all_accounting_and_preserves_lifetime_counters() {
        let mut store = EvaluationCacheStore::default();
        store.insert(key("one"), &text_output("payload"));
        store.insert(key("two"), &text_output("other"));
        let insertions = store.stats().insertions;
        store.clear();
        assert!(store.is_empty());
        assert_eq!(store.stats().retained_bytes, 0);
        assert_eq!(store.stats().insertions, insertions);
        assert_eq!(store.stats().evictions, 0);
    }

    #[test]
    fn owned_byte_accounting_detects_overflow() {
        let mut inventory = OutputInventory {
            owned_bytes: u64::MAX,
            ..OutputInventory::default()
        };
        assert!(inventory.add_string(&"x".to_owned()).is_err());
    }

    #[test]
    fn excessive_empty_output_metadata_is_rejected() {
        let mut outputs = CachedKernelOutputs::new();
        outputs.insert(
            "events".to_owned(),
            vec![MediaValue::Text(String::new()); MAX_CACHED_OUTPUT_ITEMS],
        );
        let mut store = EvaluationCacheStore::default();
        assert_eq!(
            store.insert(key("too-many"), &outputs),
            CacheInsertOutcome::ItemLimitExceeded
        );
        assert!(store.is_empty());
    }

    #[test]
    fn cache_stats_are_consistent_after_removal_and_miss() {
        let mut store = EvaluationCacheStore::default();
        let key = key("entry");
        store.insert(key.clone(), &text_output("abc"));
        assert!(store.remove(&key));
        assert!(!store.remove(&key));
        assert!(store.get(&key).is_none());
        assert_eq!(store.stats().entries, 0);
        assert_eq!(store.stats().retained_bytes, 0);
        assert_eq!(store.stats().misses, 1);
    }

    #[test]
    fn store_is_empty_after_fifo_evicts_all_entries() {
        let mut store = EvaluationCacheStore::new(EvaluationCacheLimits {
            max_entries: 1,
            max_retained_bytes: 16,
        });
        assert_eq!(
            store.insert(key("one"), &text_output("a")),
            CacheInsertOutcome::Inserted
        );
        assert_eq!(
            store.insert(key("two"), &text_output("b")),
            CacheInsertOutcome::Inserted
        );
        assert_eq!(store.stats().evictions, 1);
        assert_eq!(store.len(), 1);
        store.clear();
        assert!(store.is_empty());
    }
}
