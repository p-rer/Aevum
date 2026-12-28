use std::collections::{BTreeMap, BTreeSet};

use crate::{
    CompletedNodeRequestOutput, CompletedRequestOutputs, KernelError, KernelOutputs,
    RequestWorkGraph, RequestWorkKey, RetainedOutputBudget, RetainedOutputLimits,
    RetainedOutputSnapshot,
    cache_store::{InventoryError, inventory_retained_outputs},
    retained_output_budget::RetainedOutputReservation,
};

/// Owns completed request outputs until their exact downstream consumers reach terminal states.
pub struct CompletedRequestOutputStore {
    outputs: CompletedRequestOutputs,
    lifetimes: Vec<OutputLifetime>,
    lifetime_indices: BTreeMap<String, usize>,
    local_retained_output_budget: RetainedOutputBudget,
    process_retained_output_budget: Option<RetainedOutputBudget>,
}

struct OutputLifetime {
    consumers: BTreeSet<usize>,
    assembled_by: BTreeSet<usize>,
    terminal_by: BTreeSet<usize>,
    root_pinned: bool,
    inserted: bool,
    retained_reservations: Option<RetainedOutputReservations>,
}

struct RetainedOutputReservations {
    _local: RetainedOutputReservation,
    _process: Option<RetainedOutputReservation>,
}

impl CompletedRequestOutputStore {
    /// Builds consumer counts from unique upstream/downstream work-item pairs.
    ///
    /// Multiple ports connecting the same upstream request to one downstream request count once.
    pub fn new(
        graph: &RequestWorkGraph,
        requested_root_outputs: &[RequestWorkKey],
    ) -> Result<Self, KernelError> {
        Self::new_with_retained_output_budgets(
            graph,
            requested_root_outputs,
            RetainedOutputLimits::default(),
            None,
        )
    }

    /// Builds an output store with independent execution-local and process-wide retained budgets.
    pub fn new_with_retained_output_budgets(
        graph: &RequestWorkGraph,
        requested_root_outputs: &[RequestWorkKey],
        local_limits: RetainedOutputLimits,
        process_retained_output_budget: Option<RetainedOutputBudget>,
    ) -> Result<Self, KernelError> {
        let mut lifetimes = graph
            .items()
            .iter()
            .map(|item| OutputLifetime {
                consumers: BTreeSet::new(),
                assembled_by: BTreeSet::new(),
                terminal_by: BTreeSet::new(),
                root_pinned: requested_root_outputs.iter().any(|root| root == &item.key),
                inserted: false,
                retained_reservations: None,
            })
            .collect::<Vec<_>>();

        let lifetime_indices = graph
            .items()
            .iter()
            .enumerate()
            .map(|(index, item)| (work_key_identity(&item.key), index))
            .collect::<BTreeMap<_, _>>();

        for root in requested_root_outputs {
            if !lifetime_indices.contains_key(&work_key_identity(root)) {
                return Err(output_lifetime_error(
                    "unknown_root_output_request",
                    "A requested root output does not belong to the request work graph.",
                    root,
                ));
            }
        }

        for dependency in graph.dependencies() {
            let lifetime = &mut lifetimes[dependency.upstream_index];
            lifetime.consumers.insert(dependency.downstream_index);
        }

        Ok(Self {
            outputs: CompletedRequestOutputs::new(),
            lifetimes,
            lifetime_indices,
            local_retained_output_budget: RetainedOutputBudget::new(local_limits),
            process_retained_output_budget,
        })
    }

    /// Inserts one completed output record. Returns whether the output remains retained.
    ///
    /// Outputs with no downstream consumers are dropped immediately unless they are requested roots.
    /// Duplicate completion is rejected even when the first output was immediately dropped.
    pub fn insert(
        &mut self,
        key: &RequestWorkKey,
        outputs: KernelOutputs,
    ) -> Result<bool, KernelError> {
        let lifetime_index = self.lifetime_index(key)?;
        {
            let lifetime = &mut self.lifetimes[lifetime_index];
            if lifetime.inserted {
                return Err(output_lifetime_error(
                    "duplicate_completed_request_output",
                    "The request output store already accepted a completion for this exact request.",
                    key,
                ));
            }
            lifetime.inserted = true;
            if lifetime.consumers.is_empty() && !lifetime.root_pinned {
                return Ok(false);
            }
        }

        let inventory = inventory_retained_outputs(&outputs)
            .map_err(|error| retained_output_inventory_error(error, key))?;
        let local_reservation = self.local_retained_output_budget.reserve(&inventory, key)?;
        let process_reservation = self
            .process_retained_output_budget
            .as_ref()
            .map(|budget| budget.reserve(&inventory, key))
            .transpose()?;
        self.lifetimes[lifetime_index].retained_reservations = Some(RetainedOutputReservations {
            _local: local_reservation,
            _process: process_reservation,
        });
        self.outputs
            .entry(key.node_id.clone())
            .or_default()
            .push(CompletedNodeRequestOutput {
                request: key.request.clone(),
                outputs,
            });
        Ok(true)
    }

    /// Discards one exact request output after a later commit or state transition fails.
    ///
    /// The request remains marked as inserted, so a failed completion cannot be retried under the
    /// same work key within this store.
    pub fn discard(&mut self, key: &RequestWorkKey) -> Result<bool, KernelError> {
        let _ = self.lifetime(key)?;
        let Some((record, reservations)) = self.remove_record(key) else {
            return Ok(false);
        };
        drop(record);
        drop(reservations);
        Ok(true)
    }

    /// Borrows the retained records in the legacy assembly format.
    pub fn as_completed_outputs(&self) -> &CompletedRequestOutputs {
        &self.outputs
    }

    /// Returns completed outputs while the request's output lifetime is still active.
    pub fn get(&self, key: &RequestWorkKey) -> Result<&KernelOutputs, KernelError> {
        self.get_record(key)
            .map(|record| &record.outputs)
            .ok_or_else(|| {
                output_lifetime_error(
                    "completed_request_output_missing",
                    "The exact upstream request has no retained completed output.",
                    key,
                )
            })
    }

    /// Marks one downstream request as having assembled this upstream request's inputs.
    ///
    /// The upstream output remains retained while the consumer is active because buffer-backed
    /// input clones still share its CPU backing allocation. The retained reservation is released
    /// only when the consumer becomes terminal. This method therefore always returns false.
    pub fn mark_consumer_assembled(
        &mut self,
        upstream: &RequestWorkKey,
        downstream: &RequestWorkKey,
    ) -> Result<bool, KernelError> {
        let Some(&downstream_index) = self.lifetime_indices.get(&work_key_identity(downstream))
        else {
            return Err(output_lifetime_error(
                "unknown_request_output_consumer",
                "The downstream request is not a consumer of this exact upstream request.",
                upstream,
            ));
        };
        let lifetime = self.lifetime(upstream)?;
        if !lifetime.consumers.contains(&downstream_index) {
            return Err(output_lifetime_error(
                "unknown_request_output_consumer",
                "The downstream request is not a consumer of this exact upstream request.",
                upstream,
            ));
        }
        if lifetime.terminal_by.contains(&downstream_index) {
            return Err(output_lifetime_error(
                "request_output_consumer_already_terminal",
                "A terminal downstream request cannot assemble upstream inputs.",
                upstream,
            ));
        }
        if lifetime.assembled_by.contains(&downstream_index) {
            return Ok(false);
        }
        if self.get_record(upstream).is_none() {
            return Err(output_lifetime_error(
                "completed_request_output_missing",
                "The exact upstream request has no retained completed output.",
                upstream,
            ));
        }
        self.lifetime_mut(upstream)?
            .assembled_by
            .insert(downstream_index);
        Ok(false)
    }

    /// Marks one downstream request as terminal, allowing its upstream output to be released
    /// when every consumer is terminal.
    pub fn mark_consumer_terminal(
        &mut self,
        upstream: &RequestWorkKey,
        downstream: &RequestWorkKey,
    ) -> Result<bool, KernelError> {
        let Some(&downstream_index) = self.lifetime_indices.get(&work_key_identity(downstream))
        else {
            return Err(output_lifetime_error(
                "unknown_request_output_consumer",
                "The downstream request is not a consumer of this exact upstream request.",
                upstream,
            ));
        };
        let lifetime = self.lifetime(upstream)?;
        if !lifetime.consumers.contains(&downstream_index) {
            return Err(output_lifetime_error(
                "unknown_request_output_consumer",
                "The downstream request is not a consumer of this exact upstream request.",
                upstream,
            ));
        }
        if lifetime.terminal_by.contains(&downstream_index) {
            return Ok(false);
        }
        self.mark_consumer_completed(upstream, downstream)
    }

    fn mark_consumer_completed(
        &mut self,
        upstream: &RequestWorkKey,
        downstream: &RequestWorkKey,
    ) -> Result<bool, KernelError> {
        let Some(&downstream_index) = self.lifetime_indices.get(&work_key_identity(downstream))
        else {
            return Err(output_lifetime_error(
                "unknown_request_output_consumer",
                "The downstream request is not a consumer of this exact upstream request.",
                upstream,
            ));
        };
        let lifetime = self.lifetime(upstream)?;
        if !lifetime.consumers.contains(&downstream_index) {
            return Err(output_lifetime_error(
                "unknown_request_output_consumer",
                "The downstream request is not a consumer of this exact upstream request.",
                upstream,
            ));
        }
        if lifetime.terminal_by.contains(&downstream_index) {
            return Err(output_lifetime_error(
                "duplicate_request_output_consumption",
                "The downstream request has already consumed this upstream output.",
                upstream,
            ));
        }
        if self.get_record(upstream).is_none() {
            return Err(output_lifetime_error(
                "completed_request_output_missing",
                "The exact upstream request has no retained completed output.",
                upstream,
            ));
        }
        let lifetime = self.lifetime_mut(upstream)?;
        lifetime.terminal_by.insert(downstream_index);
        let should_release =
            lifetime.terminal_by.len() == lifetime.consumers.len() && !lifetime.root_pinned;
        if should_release {
            if let Some((record, reservations)) = self.remove_record(upstream) {
                drop(record);
                drop(reservations);
            }
        }
        Ok(should_release)
    }

    /// Transfers a requested root output to the final execution result after all consumers finish.
    pub fn take_root_output(&mut self, key: &RequestWorkKey) -> Result<KernelOutputs, KernelError> {
        let lifetime = self.lifetime(key)?;
        if !lifetime.root_pinned {
            return Err(output_lifetime_error(
                "request_output_not_pinned",
                "Only a requested root output can be transferred from the output store.",
                key,
            ));
        }
        if lifetime.terminal_by.len() != lifetime.consumers.len() {
            return Err(output_lifetime_error(
                "request_output_consumers_pending",
                "A root output cannot be transferred before all downstream consumers become terminal.",
                key,
            ));
        }
        if self.get_record(key).is_none() {
            return Err(output_lifetime_error(
                "completed_request_output_missing",
                "The requested root output is not retained in the output store.",
                key,
            ));
        }
        let (record, reservations) = self.remove_record(key).ok_or_else(|| {
            output_lifetime_error(
                "completed_request_output_missing",
                "The requested root output is not retained in the output store.",
                key,
            )
        })?;
        self.lifetime_mut(key)?.root_pinned = false;
        drop(reservations);
        Ok(record.outputs)
    }

    /// Transfers a requested root output after the entire work graph is terminal.
    ///
    /// Unlike take_root_output, this permits consumers that became blocked or cancelled to remain
    /// unconsumed. The caller must guarantee that no downstream work can execute again.
    pub fn take_root_output_after_termination(
        &mut self,
        key: &RequestWorkKey,
    ) -> Result<KernelOutputs, KernelError> {
        let lifetime = self.lifetime(key)?;
        if !lifetime.root_pinned {
            return Err(output_lifetime_error(
                "request_output_not_pinned",
                "Only a requested root output can be transferred from the output store.",
                key,
            ));
        }
        if self.get_record(key).is_none() {
            return Err(output_lifetime_error(
                "completed_request_output_missing",
                "The requested root output is not retained in the output store.",
                key,
            ));
        }
        let (record, reservations) = self.remove_record(key).ok_or_else(|| {
            output_lifetime_error(
                "completed_request_output_missing",
                "The requested root output is not retained in the output store.",
                key,
            )
        })?;
        self.lifetime_mut(key)?.root_pinned = false;
        drop(reservations);
        Ok(record.outputs)
    }

    /// Drops every retained intermediate and root output, for cancellation/failure cleanup.
    pub fn release_all(&mut self) {
        self.outputs.clear();
        for lifetime in &mut self.lifetimes {
            lifetime.root_pinned = false;
            lifetime.retained_reservations = None;
        }
    }

    /// Returns the execution-local retained-output budget snapshot.
    pub fn retained_output_snapshot(&self) -> RetainedOutputSnapshot {
        self.local_retained_output_budget.snapshot()
    }

    /// Returns the shared process retained-output budget snapshot, when configured.
    pub fn process_retained_output_snapshot(&self) -> Option<RetainedOutputSnapshot> {
        self.process_retained_output_budget
            .as_ref()
            .map(RetainedOutputBudget::snapshot)
    }

    /// Returns the number of downstream work items that have not reached a terminal state yet.
    pub fn remaining_consumers(&self, key: &RequestWorkKey) -> Result<usize, KernelError> {
        let lifetime = self.lifetime(key)?;
        Ok(lifetime.consumers.len() - lifetime.terminal_by.len())
    }

    fn lifetime_index(&self, key: &RequestWorkKey) -> Result<usize, KernelError> {
        self.lifetime_indices
            .get(&work_key_identity(key))
            .copied()
            .ok_or_else(|| {
                output_lifetime_error(
                    "unknown_request_output",
                    "The request does not belong to this output-lifetime store.",
                    key,
                )
            })
    }

    fn lifetime(&self, key: &RequestWorkKey) -> Result<&OutputLifetime, KernelError> {
        let index = self.lifetime_index(key)?;
        self.lifetimes.get(index).ok_or_else(|| {
            output_lifetime_error(
                "unknown_request_output",
                "The request does not belong to this output-lifetime store.",
                key,
            )
        })
    }

    fn lifetime_mut(&mut self, key: &RequestWorkKey) -> Result<&mut OutputLifetime, KernelError> {
        let index = self.lifetime_index(key)?;
        self.lifetimes.get_mut(index).ok_or_else(|| {
            output_lifetime_error(
                "unknown_request_output",
                "The request does not belong to this output-lifetime store.",
                key,
            )
        })
    }

    fn get_record(&self, key: &RequestWorkKey) -> Option<&CompletedNodeRequestOutput> {
        self.outputs
            .get(&key.node_id)?
            .iter()
            .find(|record| record.request == key.request)
    }

    fn remove_record(
        &mut self,
        key: &RequestWorkKey,
    ) -> Option<(
        CompletedNodeRequestOutput,
        Option<RetainedOutputReservations>,
    )> {
        let lifetime_index = self
            .lifetime_indices
            .get(&work_key_identity(key))
            .copied()?;
        let (record, remove_node) = {
            let records = self.outputs.get_mut(&key.node_id)?;
            let index = records
                .iter()
                .position(|record| record.request == key.request)?;
            let record = records.remove(index);
            (record, records.is_empty())
        };
        if remove_node {
            self.outputs.remove(&key.node_id);
        }
        let reservations = self.lifetimes[lifetime_index].retained_reservations.take();
        Some((record, reservations))
    }
}

fn retained_output_inventory_error(error: InventoryError, key: &RequestWorkKey) -> KernelError {
    match error {
        InventoryError::ItemLimitExceeded => output_lifetime_error(
            "retained_output_item_limit_exceeded",
            "The completed output contains too many values to account safely.",
            key,
        ),
        InventoryError::AccountingOverflow => output_lifetime_error(
            "retained_output_accounting_overflow",
            "The completed output memory footprint could not be accounted safely.",
            key,
        ),
        InventoryError::OpaqueBackendResource => output_lifetime_error(
            "retained_output_inventory_failed",
            "The completed output contains an unsupported backend resource.",
            key,
        ),
    }
}

fn work_key_identity(key: &RequestWorkKey) -> String {
    let time_identity = |time: &crate::MediaTime| {
        format!(
            "{}@{}/{}",
            time.ticks, time.timebase.numerator, time.timebase.denominator
        )
    };
    let optional_time_identity = |time: &Option<crate::MediaTime>| {
        time.as_ref().map_or_else(
            || "none".to_owned(),
            |time| format!("some:{}", time_identity(time)),
        )
    };
    let request = match &key.request.request {
        crate::EvaluationRequest::At { time } => format!("at:{}", time_identity(time)),
        crate::EvaluationRequest::Interval {
            interval,
            max_items,
        } => format!(
            "interval:{}:{}:max={}",
            time_identity(&interval.start),
            time_identity(&interval.end),
            max_items
        ),
        crate::EvaluationRequest::Frame {
            timestamp,
            duration,
        } => format!(
            "frame:{}:{}",
            time_identity(timestamp),
            time_identity(duration)
        ),
        crate::EvaluationRequest::AudioSamples {
            timestamp,
            sample_rate,
            frames,
        } => format!(
            "audio:{}:rate={sample_rate}:frames={frames}",
            time_identity(timestamp)
        ),
        crate::EvaluationRequest::Stream {
            start,
            end,
            max_items,
        } => format!(
            "stream:{}:{}:max={max_items}",
            optional_time_identity(start),
            optional_time_identity(end)
        ),
    };
    format!(
        "{}:{}:{}:{}:{}{}",
        key.node_id.len(),
        key.node_id,
        key.request.root_request_id,
        key.request.origin_output_id.len(),
        key.request.origin_output_id,
        request
    )
}

fn output_lifetime_error(code: &'static str, message: &str, key: &RequestWorkKey) -> KernelError {
    KernelError::new(code, message.to_owned())
        .with_execution_context(key.node_id.clone(), key.request.request.kind())
}

#[cfg(test)]
mod tests {
    use std::{
        collections::BTreeMap,
        num::{NonZeroU16, NonZeroUsize},
    };

    use aevum_core::{
        Connection, ExecutionPlan, ExecutionSemantics, Output, PlannedNode, Rational,
        ResourceRequirements,
    };

    use crate::{
        Buffer, CpuExecutionLimits, EvaluationRequest, MediaTime, MediaValue, RequestDependency,
        RequestExpansion, RetainedOutputBudget, RetainedOutputLimits, ScheduledNodeRequest,
    };

    use super::*;

    fn request(ticks: i64) -> ScheduledNodeRequest {
        ScheduledNodeRequest {
            root_request_id: 1,
            origin_output_id: "root-output".to_owned(),
            request: EvaluationRequest::At {
                time: MediaTime {
                    ticks,
                    timebase: Rational {
                        numerator: 30,
                        denominator: 1,
                    },
                },
            },
        }
    }

    fn node(id: &str, execution_index: usize) -> PlannedNode {
        PlannedNode {
            id: id.to_owned(),
            kind: "test.node".to_owned(),
            definition_version: 1,
            execution_index,
            execution: ExecutionSemantics::Stateless,
            temporal_window: aevum_core::TemporalWindow::default(),
            capabilities: Vec::new(),
            resources: ResourceRequirements {
                cpu_threads: 1,
                memory_bytes: 1,
                gpu_memory_bytes: 0,
                gpu_required: false,
            },
        }
    }

    fn connection(from_port: &str, to_node: &str, to_port: &str) -> Connection {
        Connection {
            from_node: "source".to_owned(),
            from_port: from_port.to_owned(),
            to_node: to_node.to_owned(),
            to_port: to_port.to_owned(),
        }
    }

    fn graph() -> (
        RequestWorkGraph,
        RequestWorkKey,
        RequestWorkKey,
        RequestWorkKey,
    ) {
        let source = request(0);
        let sink_a = request(1);
        let sink_b = request(2);
        let connections = vec![
            connection("out-a", "sink-a", "input-a"),
            connection("out-b", "sink-a", "input-b"),
            connection("out", "sink-b", "input"),
        ];
        let plan = ExecutionPlan {
            timebase: Rational {
                numerator: 30,
                denominator: 1,
            },
            nodes: vec![node("source", 0), node("sink-a", 1), node("sink-b", 2)],
            connections: connections.clone(),
            outputs: vec![Output {
                id: "root-output".to_owned(),
                node: "source".to_owned(),
                port: "out".to_owned(),
            }],
            required_capabilities: Vec::new(),
            estimated_cpu_threads: 1,
            estimated_memory_bytes: 1,
            estimated_gpu_memory_bytes: 0,
        };
        let expansion = RequestExpansion {
            requests_by_node: BTreeMap::from([
                ("source".to_owned(), vec![source.clone()]),
                ("sink-a".to_owned(), vec![sink_a.clone()]),
                ("sink-b".to_owned(), vec![sink_b.clone()]),
            ]),
            dependencies: vec![
                RequestDependency {
                    connection: connections[0].clone(),
                    downstream_request: sink_a.clone(),
                    upstream_request: source.clone(),
                },
                RequestDependency {
                    connection: connections[1].clone(),
                    downstream_request: sink_a.clone(),
                    upstream_request: source.clone(),
                },
                RequestDependency {
                    connection: connections[2].clone(),
                    downstream_request: sink_b.clone(),
                    upstream_request: source.clone(),
                },
            ],
        };
        let graph = RequestWorkGraph::new(
            &plan,
            &expansion,
            CpuExecutionLimits {
                max_in_flight: NonZeroUsize::new(3).unwrap(),
                max_cpu_threads: NonZeroU16::new(3).unwrap(),
                max_memory_bytes: 3,
            },
        )
        .unwrap();
        (
            graph,
            RequestWorkKey {
                node_id: "source".to_owned(),
                request: source,
            },
            RequestWorkKey {
                node_id: "sink-a".to_owned(),
                request: sink_a,
            },
            RequestWorkKey {
                node_id: "sink-b".to_owned(),
                request: sink_b,
            },
        )
    }

    fn output(value: &str) -> KernelOutputs {
        BTreeMap::from([(
            "out".to_owned(),
            vec![crate::MediaValue::Text(value.to_owned())],
        )])
    }

    fn shared_buffer_output(buffer: &Buffer) -> KernelOutputs {
        let first = buffer.view(0, 8).unwrap();
        let second = buffer.view(8, 8).unwrap();
        BTreeMap::from([(
            "out".to_owned(),
            vec![MediaValue::Event(first), MediaValue::Event(second)],
        )])
    }

    #[test]
    fn retained_output_budget_counts_shared_backing_once_and_releases_after_last_consumer() {
        let (graph, source, sink_a, sink_b) = graph();
        let mut store = CompletedRequestOutputStore::new_with_retained_output_budgets(
            &graph,
            &[],
            RetainedOutputLimits { max_bytes: 64 },
            None,
        )
        .unwrap();
        let backing = Buffer::from_cpu(vec![0_u8; 16]);
        store
            .insert(&source, shared_buffer_output(&backing))
            .unwrap();

        let retained = store.retained_output_snapshot();
        assert_eq!(retained.logical_view_bytes, 16);
        assert_eq!(retained.retained_bytes - retained.owned_bytes, 16);
        assert_eq!(retained.unique_backing_allocations, 1);

        assert!(!store.mark_consumer_assembled(&source, &sink_a).unwrap());
        assert_eq!(
            store.retained_output_snapshot().retained_bytes,
            retained.retained_bytes
        );
        assert!(!store.mark_consumer_assembled(&source, &sink_b).unwrap());
        assert_eq!(
            store.retained_output_snapshot().retained_bytes,
            retained.retained_bytes
        );
        assert!(!store.mark_consumer_terminal(&source, &sink_a).unwrap());
        assert_eq!(
            store.retained_output_snapshot().retained_bytes,
            retained.retained_bytes
        );
        assert!(store.mark_consumer_terminal(&source, &sink_b).unwrap());
        assert_eq!(store.retained_output_snapshot().retained_bytes, 0);
    }

    #[test]
    fn process_retained_output_budget_deduplicates_backing_across_stores() {
        let (graph, source, _, _) = graph();
        let process_budget = RetainedOutputBudget::new(RetainedOutputLimits { max_bytes: 64 });
        let local_limits = RetainedOutputLimits { max_bytes: 64 };
        let mut first_store = CompletedRequestOutputStore::new_with_retained_output_budgets(
            &graph,
            std::slice::from_ref(&source),
            local_limits,
            Some(process_budget.clone()),
        )
        .unwrap();
        let mut second_store = CompletedRequestOutputStore::new_with_retained_output_budgets(
            &graph,
            std::slice::from_ref(&source),
            local_limits,
            Some(process_budget.clone()),
        )
        .unwrap();
        let backing = Buffer::from_cpu(vec![0_u8; 16]);

        first_store
            .insert(&source, shared_buffer_output(&backing))
            .unwrap();
        second_store
            .insert(&source, shared_buffer_output(&backing))
            .unwrap();
        let retained = process_budget.snapshot();
        assert_eq!(retained.retained_records, 2);
        assert_eq!(retained.logical_view_bytes, 32);
        assert_eq!(retained.retained_bytes - retained.owned_bytes, 16);
        assert_eq!(retained.unique_backing_allocations, 1);

        let _first_transfer = first_store
            .take_root_output_after_termination(&source)
            .unwrap();
        assert_eq!(process_budget.snapshot().retained_records, 1);
        assert_eq!(process_budget.snapshot().unique_backing_allocations, 1);

        let _second_transfer = second_store
            .take_root_output_after_termination(&source)
            .unwrap();
        assert_eq!(process_budget.snapshot().retained_bytes, 0);
        assert_eq!(process_budget.snapshot().unique_backing_allocations, 0);
    }

    #[test]
    fn process_retained_output_limit_fails_without_retaining_the_output() {
        let (graph, source, _, _) = graph();
        let process_budget = RetainedOutputBudget::new(RetainedOutputLimits { max_bytes: 8 });
        let mut store = CompletedRequestOutputStore::new_with_retained_output_budgets(
            &graph,
            std::slice::from_ref(&source),
            RetainedOutputLimits { max_bytes: 64 },
            Some(process_budget.clone()),
        )
        .unwrap();
        let backing = Buffer::from_cpu(vec![0_u8; 16]);

        let error = store
            .insert(&source, shared_buffer_output(&backing))
            .unwrap_err();
        assert_eq!(error.code, "retained_output_budget_exceeded");
        assert_eq!(store.retained_output_snapshot().retained_bytes, 0);
        assert_eq!(process_budget.snapshot().retained_bytes, 0);
        assert_eq!(
            store.get(&source).unwrap_err().code,
            "completed_request_output_missing"
        );
    }

    #[test]
    fn counts_unique_downstream_consumers_not_connection_multiplicity() {
        let (graph, source, sink_a, sink_b) = graph();
        let mut store = CompletedRequestOutputStore::new(&graph, &[]).unwrap();
        store.insert(&source, output("source")).unwrap();

        assert_eq!(store.remaining_consumers(&source).unwrap(), 2);
        assert!(!store.mark_consumer_assembled(&source, &sink_a).unwrap());
        assert_eq!(store.remaining_consumers(&source).unwrap(), 2);
        assert!(store.get(&source).is_ok());
        assert!(!store.mark_consumer_terminal(&source, &sink_a).unwrap());
        assert_eq!(store.remaining_consumers(&source).unwrap(), 1);
        assert!(!store.mark_consumer_assembled(&source, &sink_b).unwrap());
        assert_eq!(store.remaining_consumers(&source).unwrap(), 1);
        assert!(store.get(&source).is_ok());
        assert!(store.mark_consumer_terminal(&source, &sink_b).unwrap());
        assert_eq!(store.remaining_consumers(&source).unwrap(), 0);
        assert_eq!(
            store.get(&source).unwrap_err().code,
            "completed_request_output_missing"
        );
    }

    #[test]
    fn terminal_consumers_release_outputs_and_are_idempotent() {
        let (graph, source, sink_a, sink_b) = graph();
        let mut store = CompletedRequestOutputStore::new(&graph, &[]).unwrap();
        store.insert(&source, output("source")).unwrap();

        assert!(!store.mark_consumer_terminal(&source, &sink_a).unwrap());
        assert_eq!(store.remaining_consumers(&source).unwrap(), 1);
        assert!(store.mark_consumer_terminal(&source, &sink_b).unwrap());
        assert_eq!(
            store.get(&source).unwrap_err().code,
            "completed_request_output_missing"
        );
        assert!(!store.mark_consumer_terminal(&source, &sink_b).unwrap());
    }

    #[test]
    fn consumer_assembly_and_terminal_release_are_idempotent() {
        let (graph, source, sink_a, sink_b) = graph();
        let mut store = CompletedRequestOutputStore::new(&graph, &[]).unwrap();
        store.insert(&source, output("source")).unwrap();

        assert!(!store.mark_consumer_assembled(&source, &sink_a).unwrap());
        assert!(!store.mark_consumer_assembled(&source, &sink_a).unwrap());
        assert!(store.get(&source).is_ok());
        assert!(!store.mark_consumer_terminal(&source, &sink_a).unwrap());
        assert!(store.mark_consumer_terminal(&source, &sink_b).unwrap());
        assert!(!store.mark_consumer_terminal(&source, &sink_b).unwrap());
        assert!(store.get(&source).is_err());
    }

    #[test]
    fn pins_root_output_until_transfer_after_last_consumer() {
        let (graph, source, sink_a, sink_b) = graph();
        let mut store =
            CompletedRequestOutputStore::new(&graph, std::slice::from_ref(&source)).unwrap();
        store.insert(&source, output("root")).unwrap();

        assert_eq!(
            store.take_root_output(&source).unwrap_err().code,
            "request_output_consumers_pending"
        );
        assert!(!store.mark_consumer_assembled(&source, &sink_a).unwrap());
        assert!(!store.mark_consumer_assembled(&source, &sink_b).unwrap());
        assert_eq!(store.remaining_consumers(&source).unwrap(), 2);
        assert!(!store.mark_consumer_terminal(&source, &sink_a).unwrap());
        assert!(!store.mark_consumer_terminal(&source, &sink_b).unwrap());
        assert_eq!(store.remaining_consumers(&source).unwrap(), 0);
        let transferred = store.take_root_output(&source).unwrap();
        assert!(transferred.contains_key("out"));
        assert_eq!(
            store.get(&source).unwrap_err().code,
            "completed_request_output_missing"
        );
    }

    #[test]
    fn discards_failed_output_without_allowing_duplicate_completion() {
        let (graph, source, _, _) = graph();
        let mut store =
            CompletedRequestOutputStore::new(&graph, std::slice::from_ref(&source)).unwrap();
        store.insert(&source, output("root")).unwrap();

        assert!(store.discard(&source).unwrap());
        assert_eq!(
            store.get(&source).unwrap_err().code,
            "completed_request_output_missing"
        );
        assert_eq!(
            store.insert(&source, output("retry")).unwrap_err().code,
            "duplicate_completed_request_output"
        );
    }

    #[test]
    fn transfers_root_output_after_graph_termination_with_blocked_consumers() {
        let (graph, source, _, _) = graph();
        let mut store =
            CompletedRequestOutputStore::new(&graph, std::slice::from_ref(&source)).unwrap();
        store.insert(&source, output("root")).unwrap();

        assert_eq!(
            store.take_root_output(&source).unwrap_err().code,
            "request_output_consumers_pending"
        );
        let transferred = store.take_root_output_after_termination(&source).unwrap();
        assert!(transferred.contains_key("out"));
    }

    #[test]
    fn cancellation_cleanup_releases_all_retained_outputs() {
        let (graph, source, _, _) = graph();
        let mut store =
            CompletedRequestOutputStore::new(&graph, std::slice::from_ref(&source)).unwrap();
        store.insert(&source, output("root")).unwrap();
        store.release_all();

        assert_eq!(
            store.get(&source).unwrap_err().code,
            "completed_request_output_missing"
        );
        assert_eq!(store.remaining_consumers(&source).unwrap(), 2);
    }

    #[test]
    fn rejects_unknown_consumers_and_duplicate_completions() {
        let (graph, source, _, _) = graph();
        let mut store = CompletedRequestOutputStore::new(&graph, &[]).unwrap();
        store.insert(&source, output("source")).unwrap();

        let unknown = RequestWorkKey {
            node_id: "sink-c".to_owned(),
            request: request(3),
        };
        assert_eq!(
            store
                .mark_consumer_assembled(&source, &unknown)
                .unwrap_err()
                .code,
            "unknown_request_output_consumer"
        );
        assert_eq!(
            store.insert(&source, output("duplicate")).unwrap_err().code,
            "duplicate_completed_request_output"
        );
    }

    #[test]
    fn discards_unconsumed_non_root_outputs_but_rejects_reinsertion() {
        let (graph, _, sink_a, _) = graph();
        let mut store = CompletedRequestOutputStore::new(&graph, &[]).unwrap();
        assert!(!store.insert(&sink_a, output("unused")).unwrap());
        assert_eq!(
            store.get(&sink_a).unwrap_err().code,
            "completed_request_output_missing"
        );
        assert_eq!(
            store.insert(&sink_a, output("duplicate")).unwrap_err().code,
            "duplicate_completed_request_output"
        );
    }

    #[test]
    fn request_key_index_identity_includes_lineage_origin_and_request_kind() {
        let base = RequestWorkKey {
            node_id: "node:one".to_owned(),
            request: request(1),
        };
        let different_lineage = RequestWorkKey {
            node_id: base.node_id.clone(),
            request: ScheduledNodeRequest {
                root_request_id: 2,
                ..base.request.clone()
            },
        };
        let different_origin = RequestWorkKey {
            node_id: base.node_id.clone(),
            request: ScheduledNodeRequest {
                origin_output_id: "other:root".to_owned(),
                ..base.request.clone()
            },
        };
        let different_kind = RequestWorkKey {
            node_id: base.node_id.clone(),
            request: ScheduledNodeRequest {
                request: EvaluationRequest::AudioSamples {
                    timestamp: MediaTime {
                        ticks: 1,
                        timebase: Rational {
                            numerator: 30,
                            denominator: 1,
                        },
                    },
                    sample_rate: 48_000,
                    frames: 1,
                },
                ..base.request.clone()
            },
        };

        let identity = work_key_identity(&base);
        assert_ne!(identity, work_key_identity(&different_lineage));
        assert_ne!(identity, work_key_identity(&different_origin));
        assert_ne!(identity, work_key_identity(&different_kind));
    }

    #[test]
    fn repeated_store_construction_has_identical_consumer_counts() {
        let (graph, source, _, _) = graph();
        let first = CompletedRequestOutputStore::new(&graph, &[]).unwrap();
        let second = CompletedRequestOutputStore::new(&graph, &[]).unwrap();
        assert_eq!(
            first.remaining_consumers(&source).unwrap(),
            second.remaining_consumers(&source).unwrap()
        );
    }
}
