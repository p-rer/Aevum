use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    sync::Arc,
};

use crate::{
    AudioBlock, BufferView, EvaluationCacheKey, GeometryBuffer, ImageFrame, MediaValue,
};

pub type CachedKernelOutputs = BTreeMap<String, Vec<MediaValue>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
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
struct OutputInventory {
    allocations: BTreeMap<usize, u64>,
    owned_bytes: u64,
}

impl OutputInventory {
    fn add_string(&mut self, value: &str) -> Result<(), ()> {
        let capacity = u64::try_from(value.capacity()).map_err(|_| ())?;
        self.owned_bytes = self.owned_bytes.checked_add(capacity).ok_or(())?;
        Ok(())
    }

    fn add_view(&mut self, view: &BufferView) -> Result<(), InventoryError> {
        if view.cpu_bytes().is_none() {
            return Err(InventoryError::OpaqueBackendResource);
        }
        if let Some((identity, byte_len)) = view.cpu_backing_identity() {
            match self.allocations.insert(identity, byte_len) {
                Some(previous) if previous != byte_len => {
                    return Err(InventoryError::AccountingOverflow);
                }
                _ => {}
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
                self.add_string(name).map_err(|_| InventoryError::AccountingOverflow)?;
            }
        }
        if let Some(indices) = geometry.indices() {
            self.add_view(&indices.buffer)?;
        }
        Ok(())
    }

    fn add_value(&mut self, value: &MediaValue) -> Result<(), InventoryError> {
        match value {
            MediaValue::Image(image) | MediaValue::Mask(image) => self.add_image(image)?,
            MediaValue::VideoFrame(frame) => self.add_image(&frame.image)?,
            MediaValue::AudioBlock(audio) => self.add_audio(audio)?,
            MediaValue::Geometry(geometry) => self.add_geometry(geometry)?,
            MediaValue::VectorScene(scene) => self.add_view(&scene.commands)?,
            MediaValue::Text(text) => {
                self.add_string(text).map_err(|_| InventoryError::AccountingOverflow)?;
            }
            MediaValue::Event(buffer) => self.add_view(buffer)?,
            MediaValue::Custom(payload) => {
                self.add_string(&payload.type_id)
                    .map_err(|_| InventoryError::AccountingOverflow)?;
                self.add_view(&payload.buffer)?;
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InventoryError {
    OpaqueBackendResource,
    AccountingOverflow,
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

        // Clone first so owned string capacities are measured on the allocations the entry retains.
        let retained_outputs = outputs.clone();
        let mut inventory = OutputInventory::default();
        for values in retained_outputs.values() {
            for value in values {
                if let Err(error) = inventory.add_value(value) {
                    return self.reject(match error {
                        InventoryError::OpaqueBackendResource => {
                            CacheInsertOutcome::OpaqueBackendResource
                        }
                        InventoryError::AccountingOverflow => CacheInsertOutcome::AccountingOverflow,
                    });
                }
            }
        }

        let allocations = inventory.allocations.into_iter().collect::<Vec<_>>();
        let candidate_bytes = match allocations
            .iter()
            .try_fold(inventory.owned_bytes, |total, (_, bytes)| total.checked_add(*bytes))
        {
            Some(bytes) => bytes,
            None => return self.reject(CacheInsertOutcome::AccountingOverflow),
        };
        if self.limits.max_entries == 0
            || candidate_bytes > self.limits.max_retained_bytes
        {
            return self.reject(CacheInsertOutcome::CapacityRejected);
        }

        let Some(evictions) = self.plan_evictions(&allocations, inventory.owned_bytes) else {
            return self.reject(CacheInsertOutcome::AccountingOverflow);
        };
        if evictions.is_none() {
            return self.reject(CacheInsertOutcome::CapacityRejected);
        }
        let evictions = evictions.expect("checked eviction plan");

        for _ in 0..evictions {
            self.evict_oldest();
        }

        for (identity, byte_len) in &allocations {
            match self.backing_references.get_mut(identity) {
                Some(reference) => {
                    debug_assert_eq!(reference.byte_len, *byte_len);
                    reference.entries = reference.entries.saturating_add(1);
                }
                None => {
                    self.backing_references.insert(
                        *identity,
                        BackingReference {
                            byte_len: *byte_len,
                            entries: 1,
                        },
                    );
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
                let reference = references.get_mut(identity)?;
                if reference.byte_len != *byte_len || reference.entries == 0 {
                    return None;
                }
                reference.entries -= 1;
                if reference.entries == 0 {
                    retained = retained.checked_sub(reference.byte_len)?;
                    references.remove(identity);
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
            let reference = self
                .backing_references
                .get_mut(&identity)
                .expect("entry backing allocation must be indexed");
            debug_assert_eq!(reference.byte_len, byte_len);
            reference.entries -= 1;
            if reference.entries == 0 {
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

impl Drop for EvaluationCacheStore {
    fn drop(&mut self) {
        // Keep the allocation type visible here to document that pointer identities are not
        // owning references. The entries themselves retain the actual Arc-backed buffers.
        let _ = Arc::<[u8]>::strong_count;
    }
}

