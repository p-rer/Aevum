use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
};

use serde::{Deserialize, Serialize};

use crate::{BufferView, KernelError, RequestWorkKey, cache_store::OutputInventory};

const DEFAULT_EXECUTION_RETAINED_OUTPUT_BYTES: u64 = 512 * 1024 * 1024;
const DEFAULT_PROCESS_RETAINED_OUTPUT_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetainedOutputLimits {
    pub max_bytes: u64,
}

impl Default for RetainedOutputLimits {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_EXECUTION_RETAINED_OUTPUT_BYTES,
        }
    }
}

impl RetainedOutputLimits {
    pub const fn process_default() -> Self {
        Self {
            max_bytes: DEFAULT_PROCESS_RETAINED_OUTPUT_BYTES,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetainedOutputSnapshot {
    pub limits: RetainedOutputLimits,
    pub retained_bytes: u64,
    pub logical_view_bytes: u64,
    pub owned_bytes: u64,
    pub available_bytes: u64,
    pub retained_records: usize,
    pub unique_backing_allocations: usize,
}

#[derive(Clone)]
pub struct RetainedOutputBudget {
    inner: Arc<RetainedOutputBudgetInner>,
}

struct RetainedOutputBudgetInner {
    limits: RetainedOutputLimits,
    scope: &'static str,
    state: Mutex<RetainedOutputBudgetState>,
}

#[derive(Default)]
struct RetainedOutputBudgetState {
    retained_bytes: u64,
    logical_view_bytes: u64,
    owned_bytes: u64,
    retained_records: usize,
    backing_references: HashMap<usize, BackingReference>,
}

#[derive(Clone, Copy)]
struct BackingReference {
    byte_len: u64,
    records: usize,
}

#[must_use = "dropping the reservation releases retained-output budget"]
pub(crate) struct RetainedOutputReservation {
    budget: RetainedOutputBudget,
    allocations: Vec<(usize, u64)>,
    // Keeps pointer identities valid until Drop removes their accounting entries.
    _backing_handles: Vec<BufferView>,
    owned_bytes: u64,
    logical_view_bytes: u64,
}

impl RetainedOutputBudget {
    pub fn new(limits: RetainedOutputLimits) -> Self {
        Self::new_with_scope(limits, "execution")
    }

    pub(crate) fn new_process(limits: RetainedOutputLimits) -> Self {
        Self::new_with_scope(limits, "process")
    }

    fn new_with_scope(limits: RetainedOutputLimits, scope: &'static str) -> Self {
        Self {
            inner: Arc::new(RetainedOutputBudgetInner {
                limits,
                scope,
                state: Mutex::new(RetainedOutputBudgetState::default()),
            }),
        }
    }

    pub fn limits(&self) -> RetainedOutputLimits {
        self.inner.limits
    }

    pub fn snapshot(&self) -> RetainedOutputSnapshot {
        let state = self.lock_state();
        RetainedOutputSnapshot {
            limits: self.inner.limits,
            retained_bytes: state.retained_bytes,
            logical_view_bytes: state.logical_view_bytes,
            owned_bytes: state.owned_bytes,
            available_bytes: self
                .inner
                .limits
                .max_bytes
                .saturating_sub(state.retained_bytes),
            retained_records: state.retained_records,
            unique_backing_allocations: state.backing_references.len(),
        }
    }

    pub(crate) fn reserve(
        &self,
        inventory: &OutputInventory,
        key: &RequestWorkKey,
    ) -> Result<RetainedOutputReservation, KernelError> {
        let mut state = self.lock_state();
        let mut new_backing_bytes = 0_u64;
        for (identity, byte_len) in &inventory.allocations {
            if let Some(existing) = state.backing_references.get(identity) {
                if existing.byte_len != *byte_len || existing.records.checked_add(1).is_none() {
                    return Err(self.error(
                        "retained_output_accounting_overflow",
                        "A retained output backing allocation could not be accounted safely.",
                        key,
                    ));
                }
            } else {
                new_backing_bytes = new_backing_bytes.checked_add(*byte_len).ok_or_else(|| {
                    self.error(
                        "retained_output_accounting_overflow",
                        "The retained output backing-allocation total overflowed.",
                        key,
                    )
                })?;
            }
        }

        let additional_bytes = inventory
            .owned_bytes
            .checked_add(new_backing_bytes)
            .ok_or_else(|| {
                self.error(
                    "retained_output_accounting_overflow",
                    "The retained output byte total overflowed.",
                    key,
                )
            })?;
        let projected_bytes = state
            .retained_bytes
            .checked_add(additional_bytes)
            .ok_or_else(|| {
                self.error(
                    "retained_output_accounting_overflow",
                    "The retained output byte total overflowed.",
                    key,
                )
            })?;
        let projected_records = state.retained_records.checked_add(1).ok_or_else(|| {
            self.error(
                "retained_output_accounting_overflow",
                "The retained output record count overflowed.",
                key,
            )
        })?;
        let projected_logical_view_bytes = state
            .logical_view_bytes
            .checked_add(inventory.logical_view_bytes)
            .ok_or_else(|| {
                self.error(
                    "retained_output_accounting_overflow",
                    "The retained output logical-view byte total overflowed.",
                    key,
                )
            })?;
        let projected_owned_bytes = state
            .owned_bytes
            .checked_add(inventory.owned_bytes)
            .ok_or_else(|| {
                self.error(
                    "retained_output_accounting_overflow",
                    "The retained output owned-byte total overflowed.",
                    key,
                )
            })?;

        if projected_bytes > self.inner.limits.max_bytes {
            return Err(self.error(
                "retained_output_budget_exceeded",
                &format!(
                    "The {} retained-output budget would be exceeded: {} bytes required, {} bytes available.",
                    self.inner.scope,
                    additional_bytes,
                    self.inner
                        .limits
                        .max_bytes
                        .saturating_sub(state.retained_bytes),
                ),
                key,
            ));
        }

        for (identity, byte_len) in &inventory.allocations {
            state
                .backing_references
                .entry(*identity)
                .and_modify(|reference| reference.records += 1)
                .or_insert(BackingReference {
                    byte_len: *byte_len,
                    records: 1,
                });
        }
        state.retained_bytes = projected_bytes;
        state.logical_view_bytes = projected_logical_view_bytes;
        state.owned_bytes = projected_owned_bytes;
        state.retained_records = projected_records;

        Ok(RetainedOutputReservation {
            budget: self.clone(),
            allocations: inventory
                .allocations
                .iter()
                .map(|(identity, byte_len)| (*identity, *byte_len))
                .collect(),
            _backing_handles: inventory.backing_handles.clone(),
            owned_bytes: inventory.owned_bytes,
            logical_view_bytes: inventory.logical_view_bytes,
        })
    }

    fn error(&self, code: &'static str, message: &str, key: &RequestWorkKey) -> KernelError {
        KernelError::new(code, message.to_owned())
            .with_execution_context(key.node_id.clone(), key.request.request.kind())
    }

    fn lock_state(&self) -> MutexGuard<'_, RetainedOutputBudgetState> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl Default for RetainedOutputBudget {
    fn default() -> Self {
        Self::new(RetainedOutputLimits::default())
    }
}

impl Drop for RetainedOutputReservation {
    fn drop(&mut self) {
        let mut state = self.budget.lock_state();
        state.retained_bytes = state.retained_bytes.saturating_sub(self.owned_bytes);
        state.owned_bytes = state.owned_bytes.saturating_sub(self.owned_bytes);
        state.logical_view_bytes = state
            .logical_view_bytes
            .saturating_sub(self.logical_view_bytes);
        state.retained_records = state.retained_records.saturating_sub(1);

        for (identity, byte_len) in &self.allocations {
            let release_backing =
                if let Some(reference) = state.backing_references.get_mut(identity) {
                    reference.records = reference.records.saturating_sub(1);
                    reference.records == 0
                } else {
                    false
                };
            if release_backing {
                state.backing_references.remove(identity);
                state.retained_bytes = state.retained_bytes.saturating_sub(*byte_len);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use aevum_core::Rational;

    use super::{RetainedOutputBudget, RetainedOutputLimits};
    use crate::{
        Buffer, EvaluationRequest, MediaTime, MediaValue, RequestWorkKey, ScheduledNodeRequest,
        cache_store::{OutputInventory, inventory_retained_outputs},
    };

    fn key(node_id: &str) -> RequestWorkKey {
        RequestWorkKey {
            node_id: node_id.to_owned(),
            request: ScheduledNodeRequest {
                root_request_id: 0,
                origin_output_id: "output".to_owned(),
                request: EvaluationRequest::At {
                    time: MediaTime {
                        ticks: 0,
                        timebase: Rational {
                            numerator: 30,
                            denominator: 1,
                        },
                    },
                },
            },
        }
    }

    #[test]
    fn shared_backing_allocations_are_counted_once_until_last_release() {
        let budget = RetainedOutputBudget::new(RetainedOutputLimits { max_bytes: 64 });
        let inventory = OutputInventory {
            allocations: BTreeMap::from([(7, 16)]),
            owned_bytes: 3,
            minimum_owned_bytes: 3,
            logical_view_bytes: 16,
            ..OutputInventory::default()
        };
        let first = budget.reserve(&inventory, &key("first")).unwrap();
        let second = budget.reserve(&inventory, &key("second")).unwrap();

        let snapshot = budget.snapshot();
        assert_eq!(snapshot.retained_bytes, 22);
        assert_eq!(snapshot.logical_view_bytes, 32);
        assert_eq!(snapshot.retained_records, 2);
        assert_eq!(snapshot.unique_backing_allocations, 1);

        drop(first);
        assert_eq!(budget.snapshot().retained_bytes, 19);
        drop(second);
        assert_eq!(budget.snapshot().retained_bytes, 0);
        assert_eq!(budget.snapshot().unique_backing_allocations, 0);
    }

    #[test]
    fn reservation_keeps_backing_allocation_alive_until_accounting_release() {
        let budget = RetainedOutputBudget::new(RetainedOutputLimits { max_bytes: 64 });
        let backing = Buffer::from_cpu(vec![0_u8; 16]);
        let output = BTreeMap::from([(
            "out".to_owned(),
            vec![MediaValue::Event(backing.view(0, 16).unwrap())],
        )]);
        let inventory = inventory_retained_outputs(&output).unwrap();
        assert_eq!(inventory.backing_handles.len(), 1);

        let expected_bytes = inventory.owned_bytes + 16;
        let reservation = budget.reserve(&inventory, &key("retained")).unwrap();
        drop(output);
        drop(backing);
        drop(inventory);

        assert_eq!(budget.snapshot().retained_bytes, expected_bytes);
        assert_eq!(budget.snapshot().unique_backing_allocations, 1);
        drop(reservation);
        assert_eq!(budget.snapshot().retained_bytes, 0);
        assert_eq!(budget.snapshot().unique_backing_allocations, 0);
    }

    #[test]
    fn rejects_retention_without_mutating_accounting() {
        let budget = RetainedOutputBudget::new(RetainedOutputLimits { max_bytes: 8 });
        let inventory = OutputInventory {
            allocations: BTreeMap::from([(7, 16)]),
            logical_view_bytes: 8,
            ..OutputInventory::default()
        };

        let error = match budget.reserve(&inventory, &key("oversized")) {
            Ok(_) => panic!("oversized retained output must be rejected"),
            Err(error) => error,
        };
        assert_eq!(error.code, "retained_output_budget_exceeded");
        assert_eq!(budget.snapshot().retained_bytes, 0);
        assert_eq!(budget.snapshot().retained_records, 0);
    }
}
