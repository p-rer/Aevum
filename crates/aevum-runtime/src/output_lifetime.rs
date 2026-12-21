use crate::{
    CompletedNodeRequestOutput, CompletedRequestOutputs, KernelError, KernelOutputs,
    RequestWorkGraph, RequestWorkKey,
};

/// Owns completed request outputs until their exact downstream consumers have assembled inputs.
pub struct CompletedRequestOutputStore {
    outputs: CompletedRequestOutputs,
    lifetimes: Vec<OutputLifetime>,
}

struct OutputLifetime {
    key: RequestWorkKey,
    consumers: Vec<RequestWorkKey>,
    consumed_by: Vec<RequestWorkKey>,
    root_pinned: bool,
    inserted: bool,
}

impl CompletedRequestOutputStore {
    /// Builds consumer counts from unique upstream/downstream work-item pairs.
    ///
    /// Multiple ports connecting the same upstream request to one downstream request count once.
    pub fn new(
        graph: &RequestWorkGraph,
        requested_root_outputs: &[RequestWorkKey],
    ) -> Result<Self, KernelError> {
        let mut lifetimes = graph
            .items()
            .iter()
            .map(|item| OutputLifetime {
                key: item.key.clone(),
                consumers: Vec::new(),
                consumed_by: Vec::new(),
                root_pinned: requested_root_outputs
                    .iter()
                    .any(|root| root == &item.key),
                inserted: false,
            })
            .collect::<Vec<_>>();

        for root in requested_root_outputs {
            if !lifetimes.iter().any(|lifetime| &lifetime.key == root) {
                return Err(output_lifetime_error(
                    "unknown_root_output_request",
                    "A requested root output does not belong to the request work graph.",
                    root,
                ));
            }
        }

        for dependency in graph.dependencies() {
            let upstream = &graph.items()[dependency.upstream_index].key;
            let downstream = &graph.items()[dependency.downstream_index].key;
            let lifetime = lifetimes
                .iter_mut()
                .find(|lifetime| &lifetime.key == upstream)
                .expect("request graph dependency references an existing upstream item");
            if !lifetime.consumers.contains(downstream) {
                lifetime.consumers.push(downstream.clone());
            }
        }

        Ok(Self {
            outputs: CompletedRequestOutputs::new(),
            lifetimes,
        })
    }

    /// Inserts one completed output record. Duplicate completion is rejected.
    pub fn insert(
        &mut self,
        key: &RequestWorkKey,
        outputs: KernelOutputs,
    ) -> Result<(), KernelError> {
        let lifetime = self.lifetime_mut(key)?;
        if lifetime.inserted {
            return Err(output_lifetime_error(
                "duplicate_completed_request_output",
                "The request output store already accepted a completion for this exact request.",
                key,
            ));
        }
        lifetime.inserted = true;
        if lifetime.consumers.is_empty() && !lifetime.root_pinned {
            return Ok(());
        }
        self.outputs
            .entry(key.node_id.clone())
            .or_default()
            .push(CompletedNodeRequestOutput {
                request: key.request.clone(),
                outputs,
            });
        Ok(())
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
    /// Returns true when the upstream output was released by this operation.
    pub fn mark_consumer_assembled(
        &mut self,
        upstream: &RequestWorkKey,
        downstream: &RequestWorkKey,
    ) -> Result<bool, KernelError> {
        let lifetime = self.lifetime(upstream)?;
        if !lifetime.consumers.contains(downstream) {
            return Err(output_lifetime_error(
                "unknown_request_output_consumer",
                "The downstream request is not a consumer of this exact upstream request.",
                upstream,
            ));
        }
        if lifetime.consumed_by.contains(downstream) {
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
        lifetime.consumed_by.push(downstream.clone());
        let should_release =
            lifetime.consumed_by.len() == lifetime.consumers.len() && !lifetime.root_pinned;
        if should_release {
            self.remove_record(upstream);
        }
        Ok(should_release)
    }

    /// Transfers a requested root output to the final execution result after all consumers finish.
    pub fn take_root_output(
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
        if lifetime.consumed_by.len() != lifetime.consumers.len() {
            return Err(output_lifetime_error(
                "request_output_consumers_pending",
                "A root output cannot be transferred before all downstream consumers assemble their inputs.",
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
        let record = self.remove_record(key).ok_or_else(|| {
            output_lifetime_error(
                "completed_request_output_missing",
                "The requested root output is not retained in the output store.",
                key,
            )
        })?;
        self.lifetime_mut(key)?.root_pinned = false;
        Ok(record.outputs)
    }

    /// Drops every retained intermediate and root output, for cancellation/failure cleanup.
    pub fn release_all(&mut self) {
        self.outputs.clear();
        for lifetime in &mut self.lifetimes {
            lifetime.root_pinned = false;
        }
    }

    pub fn remaining_consumers(&self, key: &RequestWorkKey) -> Result<usize, KernelError> {
        let lifetime = self.lifetime(key)?;
        Ok(lifetime.consumers.len() - lifetime.consumed_by.len())
    }

    fn lifetime(&self, key: &RequestWorkKey) -> Result<&OutputLifetime, KernelError> {
        self.lifetimes
            .iter()
            .find(|lifetime| &lifetime.key == key)
            .ok_or_else(|| {
                output_lifetime_error(
                    "unknown_request_output",
                    "The request does not belong to this output-lifetime store.",
                    key,
                )
            })
    }

    fn lifetime_mut(&mut self, key: &RequestWorkKey) -> Result<&mut OutputLifetime, KernelError> {
        self.lifetimes
            .iter_mut()
            .find(|lifetime| &lifetime.key == key)
            .ok_or_else(|| {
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

    fn remove_record(&mut self, key: &RequestWorkKey) -> Option<CompletedNodeRequestOutput> {
        let records = self.outputs.get_mut(&key.node_id)?;
        let index = records
            .iter()
            .position(|record| record.request == key.request)?;
        let record = records.remove(index);
        if records.is_empty() {
            self.outputs.remove(&key.node_id);
        }
        Some(record)
    }
}

fn output_lifetime_error(
    code: &'static str,
    message: &str,
    key: &RequestWorkKey,
) -> KernelError {
    KernelError::new(code, message.to_owned())
        .with_execution_context(key.node_id.clone(), key.request.kind())
}
