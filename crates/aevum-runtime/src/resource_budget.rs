use std::{
    collections::VecDeque,
    num::{NonZeroU16, NonZeroUsize},
    sync::{Arc, Mutex, MutexGuard},
    task::Waker,
};

use serde::{Deserialize, Serialize};

use crate::{
    CpuResourceUsage, KernelError, RequestWorkGraph, RetainedOutputBudget, RetainedOutputLimits,
    RetainedOutputSnapshot,
};

/// Hard aggregate CPU admission limits shared by executions in one process.
///
/// Defaults use the host's logical CPU count, a 4 GiB declared-memory budget, and at most 64
/// registered executions. These are scheduler reservations, not operating-system limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CpuProcessLimits {
    /// Maximum number of concurrently admitted work items.
    pub max_in_flight: NonZeroUsize,
    /// Maximum aggregate CPU-thread reservation.
    pub max_cpu_threads: NonZeroU16,
    /// Maximum aggregate declared-memory reservation, in bytes.
    pub max_memory_bytes: u64,
    /// Maximum number of registered coordinators, including those not currently waiting.
    pub max_registered_executions: NonZeroUsize,
}

impl Default for CpuProcessLimits {
    fn default() -> Self {
        let available = std::thread::available_parallelism()
            .map(NonZeroUsize::get)
            .unwrap_or(1)
            .min(usize::from(u16::MAX));
        let cpu_threads =
            u16::try_from(available).expect("available CPU thread count is clamped to u16");
        Self {
            max_in_flight: NonZeroUsize::new(available).expect("available is non-zero"),
            max_cpu_threads: NonZeroU16::new(cpu_threads)
                .expect("available CPU thread count is non-zero"),
            max_memory_bytes: 4 * 1024 * 1024 * 1024,
            max_registered_executions: NonZeroUsize::new(64)
                .expect("64 registered executions is non-zero"),
        }
    }
}

/// Bounded aggregate resource state for one process-local execution budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CpuProcessResourceSnapshot {
    /// Configured aggregate admission limits.
    pub limits: CpuProcessLimits,
    /// Currently reserved process-wide resources.
    pub reserved: CpuResourceUsage,
    /// Highest simultaneously reserved process-wide resources since budget creation.
    #[serde(default)]
    pub peak_reserved: CpuResourceUsage,
    /// Remaining admission capacity.
    pub available: CpuResourceUsage,
    /// Coordinators currently queued for process resources.
    pub waiting_executions: usize,
    /// Coordinators holding a registration token with this budget.
    pub registered_executions: usize,
    /// Retained completed-output memory shared by all coordinators using this budget.
    pub retained_output: RetainedOutputSnapshot,
}

#[derive(Clone)]
pub struct CpuProcessResourceBudget {
    inner: Arc<CpuProcessResourceBudgetInner>,
}

struct CpuProcessResourceBudgetInner {
    limits: CpuProcessLimits,
    state: Mutex<CpuProcessResourceBudgetState>,
    retained_output_budget: RetainedOutputBudget,
}

struct CpuProcessResourceBudgetState {
    usage: CpuResourceUsage,
    peak_usage: CpuResourceUsage,
    waiters: VecDeque<CpuProcessWaiterEntry>,
    next_waiter_id: u64,
    registered_executions: usize,
}

struct CpuProcessWaiterEntry {
    id: u64,
    usage: CpuResourceUsage,
    waker: Waker,
}

pub(crate) struct CpuProcessWaiter {
    budget: CpuProcessResourceBudget,
    id: u64,
}

pub(crate) struct CpuProcessReservation {
    budget: CpuProcessResourceBudget,
    usage: CpuResourceUsage,
}

impl Default for CpuProcessResourceBudget {
    fn default() -> Self {
        Self::new(CpuProcessLimits::default())
    }
}

impl CpuProcessResourceBudget {
    /// Creates a shareable process-local budget with the supplied limits.
    pub fn new(limits: CpuProcessLimits) -> Self {
        Self::new_with_retained_output_limits(limits, RetainedOutputLimits::process_default())
    }

    /// Creates a process budget with an independently configured retained-output memory cap.
    pub fn new_with_retained_output_limits(
        limits: CpuProcessLimits,
        retained_output_limits: RetainedOutputLimits,
    ) -> Self {
        Self {
            inner: Arc::new(CpuProcessResourceBudgetInner {
                limits,
                state: Mutex::new(CpuProcessResourceBudgetState {
                    usage: CpuResourceUsage::default(),
                    peak_usage: CpuResourceUsage::default(),
                    waiters: VecDeque::new(),
                    next_waiter_id: 1,
                    registered_executions: 0,
                }),
                retained_output_budget: RetainedOutputBudget::new_process(retained_output_limits),
            }),
        }
    }

    /// Returns the immutable limits configured for this budget.
    pub fn limits(&self) -> CpuProcessLimits {
        self.inner.limits
    }

    /// Returns the shared process-wide retained-output budget handle.
    pub fn retained_output_budget(&self) -> RetainedOutputBudget {
        self.inner.retained_output_budget.clone()
    }

    /// Returns the current retained-output budget snapshot.
    pub fn retained_output_snapshot(&self) -> RetainedOutputSnapshot {
        self.inner.retained_output_budget.snapshot()
    }

    /// Returns a serializable snapshot without changing admission state.
    pub fn snapshot(&self) -> CpuProcessResourceSnapshot {
        let state = lock_state(&self.inner);
        let usage = state.usage;
        CpuProcessResourceSnapshot {
            limits: self.inner.limits,
            reserved: usage,
            peak_reserved: state.peak_usage,
            available: CpuResourceUsage {
                in_flight: self
                    .inner
                    .limits
                    .max_in_flight
                    .get()
                    .saturating_sub(usage.in_flight),
                cpu_threads: self
                    .inner
                    .limits
                    .max_cpu_threads
                    .get()
                    .saturating_sub(usage.cpu_threads),
                memory_bytes: self
                    .inner
                    .limits
                    .max_memory_bytes
                    .saturating_sub(usage.memory_bytes),
            },
            waiting_executions: state.waiters.len(),
            registered_executions: state.registered_executions,
            retained_output: self.inner.retained_output_budget.snapshot(),
        }
    }

    pub(crate) fn validate_graph(&self, graph: &RequestWorkGraph) -> Result<(), KernelError> {
        for item in graph.items() {
            let requirements = &item.resource_requirements;
            if requirements.cpu_threads > self.inner.limits.max_cpu_threads.get()
                || requirements.memory_bytes > self.inner.limits.max_memory_bytes
            {
                return Err(KernelError::new(
                    "process_resource_request_exceeds_budget",
                    format!(
                        "The request requires {} CPU threads and {} bytes, exceeding the process limits of {} threads and {} bytes.",
                        requirements.cpu_threads,
                        requirements.memory_bytes,
                        self.inner.limits.max_cpu_threads,
                        self.inner.limits.max_memory_bytes
                    ),
                )
                .with_execution_context(
                    item.key.node_id.clone(),
                    item.key.request.request.kind(),
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn register_waiter(&self) -> Result<CpuProcessWaiter, KernelError> {
        let mut state = lock_state(&self.inner);
        if state.registered_executions >= self.inner.limits.max_registered_executions.get() {
            return Err(KernelError::new(
                "process_waiter_limit_exceeded",
                "The process resource budget reached its configured registered execution limit.",
            ));
        }
        let id = state.next_waiter_id;
        state.next_waiter_id = id.checked_add(1).ok_or_else(|| {
            KernelError::new(
                "process_waiter_id_exhausted",
                "The process resource waiter identifier space is exhausted.",
            )
        })?;
        state.registered_executions += 1;
        Ok(CpuProcessWaiter {
            budget: self.clone(),
            id,
        })
    }
}

impl CpuProcessWaiter {
    /// Rejects a request that can never fit before it enters the process FIFO wait queue.
    pub(crate) fn validate_requirements(
        &self,
        requirements: &aevum_core::ResourceRequirements,
        key: &crate::RequestWorkKey,
    ) -> Result<(), KernelError> {
        let limits = self.budget.inner.limits;
        if requirements.cpu_threads > limits.max_cpu_threads.get()
            || requirements.memory_bytes > limits.max_memory_bytes
        {
            return Err(KernelError::new(
                "process_resource_request_exceeds_budget",
                format!(
                    "The request requires {} CPU threads and {} bytes, exceeding the process limits of {} threads and {} bytes.",
                    requirements.cpu_threads,
                    requirements.memory_bytes,
                    limits.max_cpu_threads,
                    limits.max_memory_bytes
                ),
            )
            .with_execution_context(
                key.node_id.clone(),
                key.request.request.kind(),
            ));
        }
        Ok(())
    }

    pub(crate) fn try_reserve(
        &self,
        requirements: &aevum_core::ResourceRequirements,
        waker: &Waker,
    ) -> Option<CpuProcessReservation> {
        let limits = self.budget.inner.limits;
        let requested = CpuResourceUsage {
            in_flight: 1,
            cpu_threads: requirements.cpu_threads,
            memory_bytes: requirements.memory_bytes,
        };
        let mut state = lock_state(&self.budget.inner);

        if let Some(position) = state.waiters.iter().position(|waiter| waiter.id == self.id) {
            {
                let waiter = &mut state.waiters[position];
                waiter.usage = requested;
                if !waiter.waker.will_wake(waker) {
                    waiter.waker = waker.clone();
                }
            }
            if position != 0 || !can_reserve(state.usage, requested, limits) {
                return None;
            }

            let removed = state.waiters.pop_front();
            debug_assert!(removed.as_ref().is_some_and(|waiter| waiter.id == self.id));
            drop(removed);
            reserve_usage(&mut state.usage, requested);
            let current_usage = state.usage;
            update_peak_usage(&mut state.peak_usage, current_usage);
            let next_waker = front_waker_if_admissible(&state, limits);
            drop(state);
            if let Some(waker) = next_waker {
                waker.wake();
            }
            return Some(CpuProcessReservation {
                budget: self.budget.clone(),
                usage: requested,
            });
        }

        if state.waiters.is_empty() && can_reserve(state.usage, requested, limits) {
            reserve_usage(&mut state.usage, requested);
            let current_usage = state.usage;
            update_peak_usage(&mut state.peak_usage, current_usage);
            return Some(CpuProcessReservation {
                budget: self.budget.clone(),
                usage: requested,
            });
        }

        state.waiters.push_back(CpuProcessWaiterEntry {
            id: self.id,
            usage: requested,
            waker: waker.clone(),
        });
        None
    }

    pub(crate) fn is_queued(&self) -> bool {
        lock_state(&self.budget.inner)
            .waiters
            .iter()
            .any(|waiter| waiter.id == self.id)
    }

    pub(crate) fn leave_wait_queue(&self) {
        let mut state = lock_state(&self.budget.inner);
        let was_front = remove_waiter(&mut state, self.id);
        let next_waker = if was_front {
            front_waker_if_admissible(&state, self.budget.inner.limits)
        } else {
            None
        };
        drop(state);
        if let Some(waker) = next_waker {
            waker.wake();
        }
    }
}

impl Drop for CpuProcessWaiter {
    fn drop(&mut self) {
        let mut state = lock_state(&self.budget.inner);
        let was_front = remove_waiter(&mut state, self.id);
        debug_assert!(state.registered_executions > 0);
        state.registered_executions = state.registered_executions.saturating_sub(1);
        let next_waker = if was_front {
            front_waker_if_admissible(&state, self.budget.inner.limits)
        } else {
            None
        };
        drop(state);
        if let Some(waker) = next_waker {
            waker.wake();
        }
    }
}

impl Drop for CpuProcessReservation {
    fn drop(&mut self) {
        let next_waker = {
            let mut state = lock_state(&self.budget.inner);
            release_usage(&mut state.usage, self.usage);
            front_waker_if_admissible(&state, self.budget.inner.limits)
        };
        if let Some(waker) = next_waker {
            waker.wake();
        }
    }
}

fn can_reserve(
    usage: CpuResourceUsage,
    requested: CpuResourceUsage,
    limits: CpuProcessLimits,
) -> bool {
    usage
        .in_flight
        .checked_add(requested.in_flight)
        .is_some_and(|used| used <= limits.max_in_flight.get())
        && usage
            .cpu_threads
            .checked_add(requested.cpu_threads)
            .is_some_and(|used| used <= limits.max_cpu_threads.get())
        && usage
            .memory_bytes
            .checked_add(requested.memory_bytes)
            .is_some_and(|used| used <= limits.max_memory_bytes)
}

fn reserve_usage(usage: &mut CpuResourceUsage, requested: CpuResourceUsage) {
    debug_assert!(usage.in_flight.checked_add(requested.in_flight).is_some());
    debug_assert!(
        usage
            .cpu_threads
            .checked_add(requested.cpu_threads)
            .is_some()
    );
    debug_assert!(
        usage
            .memory_bytes
            .checked_add(requested.memory_bytes)
            .is_some()
    );
    usage.in_flight += requested.in_flight;
    usage.cpu_threads += requested.cpu_threads;
    usage.memory_bytes += requested.memory_bytes;
}

fn update_peak_usage(peak: &mut CpuResourceUsage, current: CpuResourceUsage) {
    peak.in_flight = peak.in_flight.max(current.in_flight);
    peak.cpu_threads = peak.cpu_threads.max(current.cpu_threads);
    peak.memory_bytes = peak.memory_bytes.max(current.memory_bytes);
}

fn release_usage(usage: &mut CpuResourceUsage, reservation: CpuResourceUsage) {
    debug_assert!(usage.in_flight >= reservation.in_flight);
    debug_assert!(usage.cpu_threads >= reservation.cpu_threads);
    debug_assert!(usage.memory_bytes >= reservation.memory_bytes);
    usage.in_flight = usage.in_flight.saturating_sub(reservation.in_flight);
    usage.cpu_threads = usage.cpu_threads.saturating_sub(reservation.cpu_threads);
    usage.memory_bytes = usage.memory_bytes.saturating_sub(reservation.memory_bytes);
}

fn front_waker_if_admissible(
    state: &CpuProcessResourceBudgetState,
    limits: CpuProcessLimits,
) -> Option<Waker> {
    state
        .waiters
        .front()
        .filter(|waiter| can_reserve(state.usage, waiter.usage, limits))
        .map(|waiter| waiter.waker.clone())
}

fn remove_waiter(state: &mut CpuProcessResourceBudgetState, id: u64) -> bool {
    let Some(position) = state.waiters.iter().position(|waiter| waiter.id == id) else {
        return false;
    };
    let removed = state.waiters.remove(position);
    debug_assert!(removed.as_ref().is_some_and(|waiter| waiter.id == id));
    drop(removed);
    position == 0
}

fn lock_state(
    inner: &CpuProcessResourceBudgetInner,
) -> MutexGuard<'_, CpuProcessResourceBudgetState> {
    inner
        .state
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        sync::{
            Arc, Barrier,
            atomic::{AtomicUsize, Ordering},
        },
        task::{Wake, Waker},
    };

    use aevum_core::{Rational, ResourceRequirements};

    use crate::{
        EvaluationRequest, MediaTime, RequestWorkKey, ScheduledNodeRequest,
        cache_store::OutputInventory,
    };

    use super::*;

    #[derive(Default)]
    struct WakeCounter(AtomicUsize);

    impl Wake for WakeCounter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn limits(max_registered_executions: usize) -> CpuProcessLimits {
        CpuProcessLimits {
            max_in_flight: NonZeroUsize::new(2).unwrap(),
            max_cpu_threads: NonZeroU16::new(4).unwrap(),
            max_memory_bytes: 128,
            max_registered_executions: NonZeroUsize::new(max_registered_executions).unwrap(),
        }
    }

    fn requirements(cpu_threads: u16, memory_bytes: u64) -> ResourceRequirements {
        ResourceRequirements {
            cpu_threads,
            memory_bytes,
            gpu_memory_bytes: 0,
            gpu_required: false,
        }
    }

    fn request_key(node_id: &str) -> RequestWorkKey {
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
    fn retained_output_budget_is_independent_of_active_reservations() {
        let budget = CpuProcessResourceBudget::new_with_retained_output_limits(
            limits(1),
            RetainedOutputLimits { max_bytes: 64 },
        );
        let retained_output_budget = budget.retained_output_budget();
        let inventory = OutputInventory {
            allocations: BTreeMap::from([(17, 16)]),
            owned_bytes: 3,
            logical_view_bytes: 8,
            ..OutputInventory::default()
        };
        let reservation = retained_output_budget
            .reserve(&inventory, &request_key("node"))
            .unwrap();

        let snapshot = budget.snapshot();
        assert_eq!(snapshot.reserved, CpuResourceUsage::default());
        assert_eq!(snapshot.retained_output.retained_bytes, 19);
        assert_eq!(snapshot.retained_output.logical_view_bytes, 8);
        assert_eq!(snapshot.retained_output.available_bytes, 45);

        drop(reservation);
        assert_eq!(budget.snapshot().retained_output.retained_bytes, 0);
    }

    #[test]
    fn process_retained_output_limit_rejects_without_changing_accounting() {
        let budget = CpuProcessResourceBudget::new_with_retained_output_limits(
            limits(1),
            RetainedOutputLimits { max_bytes: 8 },
        );
        let inventory = OutputInventory {
            allocations: BTreeMap::from([(17, 16)]),
            logical_view_bytes: 8,
            ..OutputInventory::default()
        };
        let error = match budget
            .retained_output_budget()
            .reserve(&inventory, &request_key("node"))
        {
            Ok(_) => panic!("oversized process retained output must be rejected"),
            Err(error) => error,
        };

        assert_eq!(error.code, "retained_output_budget_exceeded");
        assert_eq!(budget.snapshot().retained_output.retained_bytes, 0);
        assert_eq!(budget.snapshot().retained_output.retained_records, 0);
    }

    #[test]
    fn default_process_limits_are_bounded_and_nonzero() {
        let limits = CpuProcessLimits::default();
        assert!(limits.max_in_flight.get() > 0);
        assert!(limits.max_cpu_threads.get() > 0);
        assert_eq!(limits.max_memory_bytes, 4 * 1024 * 1024 * 1024);
        assert_eq!(limits.max_registered_executions.get(), 64);
    }

    #[test]
    fn reservations_account_for_cpu_and_memory_and_release_on_drop() {
        let budget = CpuProcessResourceBudget::new(limits(2));
        let waiter = budget.register_waiter().unwrap();
        let reservation = waiter
            .try_reserve(&requirements(3, 96), Waker::noop())
            .unwrap();

        let snapshot = budget.snapshot();
        assert_eq!(snapshot.reserved.in_flight, 1);
        assert_eq!(snapshot.reserved.cpu_threads, 3);
        assert_eq!(snapshot.reserved.memory_bytes, 96);
        assert_eq!(
            snapshot.peak_reserved,
            CpuResourceUsage {
                in_flight: 1,
                cpu_threads: 3,
                memory_bytes: 96,
            }
        );
        assert_eq!(snapshot.available.in_flight, 1);
        assert_eq!(snapshot.available.cpu_threads, 1);
        assert_eq!(snapshot.available.memory_bytes, 32);
        let serialized = serde_json::to_value(snapshot).unwrap();
        assert_eq!(serialized["reserved"]["cpu_threads"].as_u64(), Some(3));
        assert_eq!(serialized["peak_reserved"]["cpu_threads"].as_u64(), Some(3));
        assert_eq!(serialized["waiting_executions"].as_u64(), Some(0));
        let mut legacy_serialized = serialized.clone();
        legacy_serialized
            .as_object_mut()
            .unwrap()
            .remove("peak_reserved");
        let legacy_snapshot: CpuProcessResourceSnapshot =
            serde_json::from_value(legacy_serialized).unwrap();
        assert_eq!(legacy_snapshot.peak_reserved, CpuResourceUsage::default());

        drop(reservation);
        let snapshot = budget.snapshot();
        assert_eq!(snapshot.reserved, CpuResourceUsage::default());
        assert_eq!(
            snapshot.peak_reserved.memory_bytes, 96,
            "peak usage must survive reservation release"
        );
        assert_eq!(snapshot.available.in_flight, 2);
        assert_eq!(snapshot.available.cpu_threads, 4);
        assert_eq!(snapshot.available.memory_bytes, 128);
        assert_eq!(snapshot.registered_executions, 1);
    }

    #[test]
    fn waiting_executions_are_admitted_in_fifo_order_and_woken_on_release() {
        let budget = CpuProcessResourceBudget::new(limits(3));
        let first = budget.register_waiter().unwrap();
        let second = budget.register_waiter().unwrap();
        let third = budget.register_waiter().unwrap();
        let request = requirements(4, 128);
        let held = first.try_reserve(&request, Waker::noop()).unwrap();

        let second_wakes = Arc::new(WakeCounter::default());
        let third_wakes = Arc::new(WakeCounter::default());
        let second_waker = Waker::from(second_wakes.clone());
        let third_waker = Waker::from(third_wakes.clone());
        assert!(second.try_reserve(&request, &second_waker).is_none());
        assert!(third.try_reserve(&request, &third_waker).is_none());
        assert_eq!(budget.snapshot().waiting_executions, 2);

        drop(held);
        assert_eq!(second_wakes.0.load(Ordering::SeqCst), 1);
        assert_eq!(third_wakes.0.load(Ordering::SeqCst), 0);
        assert!(third.try_reserve(&request, &third_waker).is_none());

        let second_reservation = second.try_reserve(&request, &second_waker).unwrap();
        assert_eq!(third_wakes.0.load(Ordering::SeqCst), 0);
        drop(second_reservation);
        assert_eq!(third_wakes.0.load(Ordering::SeqCst), 1);

        let third_reservation = third.try_reserve(&request, &third_waker).unwrap();
        assert_eq!(budget.snapshot().reserved.cpu_threads, 4);
        drop(third_reservation);
        assert_eq!(budget.snapshot().reserved, CpuResourceUsage::default());
    }

    #[test]
    fn a_front_waiter_blocks_later_requests_that_would_fit() {
        let budget = CpuProcessResourceBudget::new(limits(3));
        let active = budget.register_waiter().unwrap();
        let front = budget.register_waiter().unwrap();
        let later = budget.register_waiter().unwrap();
        let held = active
            .try_reserve(&requirements(2, 64), Waker::noop())
            .unwrap();

        let front_wakes = Arc::new(WakeCounter::default());
        let later_wakes = Arc::new(WakeCounter::default());
        let front_waker = Waker::from(front_wakes.clone());
        let later_waker = Waker::from(later_wakes.clone());
        assert!(
            front
                .try_reserve(&requirements(3, 80), &front_waker)
                .is_none()
        );
        assert!(
            later
                .try_reserve(&requirements(2, 64), &later_waker)
                .is_none()
        );
        assert_eq!(budget.snapshot().waiting_executions, 2);

        drop(held);
        assert_eq!(front_wakes.0.load(Ordering::SeqCst), 1);
        assert_eq!(later_wakes.0.load(Ordering::SeqCst), 0);
        assert!(
            later
                .try_reserve(&requirements(2, 64), &later_waker)
                .is_none()
        );

        let front_reservation = front
            .try_reserve(&requirements(3, 80), &front_waker)
            .unwrap();
        assert_eq!(later_wakes.0.load(Ordering::SeqCst), 0);
        drop(front_reservation);
        assert_eq!(later_wakes.0.load(Ordering::SeqCst), 1);

        let later_reservation = later
            .try_reserve(&requirements(2, 64), &later_waker)
            .unwrap();
        drop(later_reservation);
        assert_eq!(budget.snapshot().reserved, CpuResourceUsage::default());
    }

    #[test]
    fn withdrawing_a_waiter_only_wakes_the_next_when_its_request_fits() {
        let budget = CpuProcessResourceBudget::new(limits(3));
        let first = budget.register_waiter().unwrap();
        let second = budget.register_waiter().unwrap();
        let third = budget.register_waiter().unwrap();
        let request = requirements(4, 128);
        let held = first.try_reserve(&request, Waker::noop()).unwrap();

        let second_waker = Waker::from(Arc::new(WakeCounter::default()));
        let third_wakes = Arc::new(WakeCounter::default());
        let third_waker = Waker::from(third_wakes.clone());
        assert!(second.try_reserve(&request, &second_waker).is_none());
        assert!(third.try_reserve(&request, &third_waker).is_none());

        second.leave_wait_queue();
        assert_eq!(third_wakes.0.load(Ordering::SeqCst), 0);
        drop(second);
        drop(held);
        assert_eq!(third_wakes.0.load(Ordering::SeqCst), 1);

        let reservation = third.try_reserve(&request, &third_waker).unwrap();
        drop(reservation);
        drop(first);
        assert_eq!(budget.snapshot().registered_executions, 1);
        assert_eq!(budget.snapshot().waiting_executions, 0);
    }

    #[test]
    fn resource_arithmetic_handles_integer_boundaries_without_overflow() {
        let budget = CpuProcessResourceBudget::new(CpuProcessLimits {
            max_in_flight: NonZeroUsize::new(2).unwrap(),
            max_cpu_threads: NonZeroU16::new(u16::MAX).unwrap(),
            max_memory_bytes: u64::MAX,
            max_registered_executions: NonZeroUsize::new(2).unwrap(),
        });
        let first = budget.register_waiter().unwrap();
        let second = budget.register_waiter().unwrap();
        let held = first
            .try_reserve(&requirements(u16::MAX, u64::MAX), Waker::noop())
            .unwrap();
        let second_wakes = Arc::new(WakeCounter::default());
        let second_waker = Waker::from(second_wakes.clone());

        assert!(
            second
                .try_reserve(&requirements(1, 1), &second_waker)
                .is_none()
        );
        drop(held);
        assert_eq!(second_wakes.0.load(Ordering::SeqCst), 1);
        let reservation = second
            .try_reserve(&requirements(1, 1), &second_waker)
            .unwrap();
        drop(reservation);
        assert_eq!(budget.snapshot().reserved, CpuResourceUsage::default());
    }

    #[test]
    fn concurrent_reservations_cannot_overcommit_the_process_budget() {
        let budget = CpuProcessResourceBudget::new(limits(2));
        let first = budget.register_waiter().unwrap();
        let second = budget.register_waiter().unwrap();
        let start = Arc::new(Barrier::new(2));
        let finish = Arc::new(Barrier::new(2));
        let request = requirements(4, 128);
        let first_request = request.clone();
        let second_request = request.clone();

        let first_start = start.clone();
        let first_finish = finish.clone();
        let first_thread = std::thread::spawn(move || {
            first_start.wait();
            let reservation = first.try_reserve(&first_request, Waker::noop());
            let acquired = reservation.is_some();
            first_finish.wait();
            drop(reservation);
            (first, acquired)
        });

        let second_start = start.clone();
        let second_finish = finish.clone();
        let second_thread = std::thread::spawn(move || {
            second_start.wait();
            let reservation = second.try_reserve(&second_request, Waker::noop());
            let acquired = reservation.is_some();
            second_finish.wait();
            drop(reservation);
            (second, acquired)
        });

        let (first, first_acquired) = first_thread.join().unwrap();
        let (second, second_acquired) = second_thread.join().unwrap();
        assert_ne!(first_acquired, second_acquired);
        assert_eq!(budget.snapshot().reserved, CpuResourceUsage::default());
        assert_eq!(budget.snapshot().waiting_executions, 1);

        let waiting = if first_acquired { second } else { first };
        let reservation = waiting.try_reserve(&request, Waker::noop()).unwrap();
        drop(reservation);
        drop(waiting);
        assert_eq!(budget.snapshot().reserved, CpuResourceUsage::default());
        assert_eq!(budget.snapshot().waiting_executions, 0);
        assert_eq!(budget.snapshot().registered_executions, 1);
    }

    #[test]
    fn waiter_identifier_exhaustion_does_not_consume_a_registration() {
        let budget = CpuProcessResourceBudget::new(limits(1));
        lock_state(&budget.inner).next_waiter_id = u64::MAX;

        let error = match budget.register_waiter() {
            Ok(_) => panic!("an exhausted waiter identifier must be rejected"),
            Err(error) => error,
        };
        assert_eq!(error.code, "process_waiter_id_exhausted");
        assert_eq!(budget.snapshot().registered_executions, 0);
    }

    #[test]
    fn registered_execution_waiters_are_bounded() {
        let budget = CpuProcessResourceBudget::new(limits(1));
        let waiter = budget.register_waiter().unwrap();
        assert_eq!(
            budget.register_waiter().err().unwrap().code,
            "process_waiter_limit_exceeded"
        );
        drop(waiter);
        assert!(budget.register_waiter().is_ok());
    }
}
