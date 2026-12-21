use aevum_core::StateScope;

use crate::{
    EvaluationRequest, KernelError, KernelExecutor, KernelStateScopeKey, MediaTime,
    ScheduledNodeRequest,
};

/// Resolves the canonical state identity for one exact scheduled node request.
pub fn resolve_kernel_state_scope_key(
    executor: &KernelExecutor,
    scheduled: &ScheduledNodeRequest,
) -> Result<Option<KernelStateScopeKey>, KernelError> {
    let Some(scope) = executor.definition().state_scope() else {
        return Ok(None);
    };
    scheduled.request.validate().map_err(|error| {
        KernelError::new(error.code, error.message)
            .with_execution_context(executor.node_id().to_owned(), scheduled.request.kind())
    })?;
    resolve_scope_key(scope, executor.node_id(), scheduled).map(Some)
}

fn resolve_scope_key(
    scope: &StateScope,
    node_id: &str,
    scheduled: &ScheduledNodeRequest,
) -> Result<KernelStateScopeKey, KernelError> {
    let key = match scope {
        StateScope::PerNode => KernelStateScopeKey::Node,
        StateScope::PerStream => {
            if scheduled.origin_output_id.trim().is_empty() {
                return Err(scope_error(
                    "invalid_kernel_state_scope_key",
                    "A per-stream request requires a non-empty root output identity.",
                    node_id,
                    scheduled,
                ));
            }
            KernelStateScopeKey::Stream(scheduled.origin_output_id.clone())
        }
        StateScope::PerFrame => {
            let EvaluationRequest::Frame { timestamp, .. } = &scheduled.request else {
                return Err(scope_error(
                    "state_scope_request_mismatch",
                    "Per-frame state requires a frame evaluation request.",
                    node_id,
                    scheduled,
                ));
            };
            KernelStateScopeKey::Request(canonical_time(timestamp).map_err(|message| {
                scope_error("invalid_state_scope_time", &message, node_id, scheduled)
            })?)
        }
        StateScope::PerRequest => KernelStateScopeKey::Request(format!(
            "root:{}:{}",
            scheduled.root_request_id,
            canonical_request(&scheduled.request).map_err(|message| {
                scope_error("invalid_state_scope_request", &message, node_id, scheduled)
            })?
        )),
    };
    Ok(key)
}

fn scope_error(
    code: &'static str,
    message: &str,
    node_id: &str,
    scheduled: &ScheduledNodeRequest,
) -> KernelError {
    KernelError::new(code, message.to_owned())
        .with_execution_context(node_id.to_owned(), scheduled.request.kind())
}

fn canonical_time(time: &MediaTime) -> Result<String, String> {
    if !time.is_valid() {
        return Err("A state-scope timestamp must use a positive rational timebase.".to_owned());
    }
    let numerator = i128::from(time.ticks)
        .checked_mul(i128::from(time.timebase.denominator))
        .ok_or_else(|| {
            "The exact timestamp numerator exceeds the supported integer range.".to_owned()
        })?;
    let denominator = u128::try_from(time.timebase.numerator)
        .map_err(|_| "The exact timestamp denominator must be positive.".to_owned())?;
    let divisor = gcd(numerator.unsigned_abs(), denominator);
    let reduced_numerator = numerator
        / i128::try_from(divisor).map_err(|_| {
            "The exact timestamp reduction exceeds the supported integer range.".to_owned()
        })?;
    let reduced_denominator = denominator / divisor;
    Ok(format!("{reduced_numerator}/{reduced_denominator}"))
}

fn canonical_request(request: &EvaluationRequest) -> Result<String, String> {
    let encode_optional_time = |time: &Option<MediaTime>| -> Result<String, String> {
        time.as_ref()
            .map(canonical_time)
            .transpose()
            .map(|value| value.map_or_else(|| "none".to_owned(), |time| format!("some:{time}")))
    };
    match request {
        EvaluationRequest::At { time } => Ok(format!("at:{}", canonical_time(time)?)),
        EvaluationRequest::Interval {
            interval,
            max_items,
        } => Ok(format!(
            "interval:{}:{}:max={}",
            canonical_time(&interval.start)?,
            canonical_time(&interval.end)?,
            max_items
        )),
        EvaluationRequest::Frame {
            timestamp,
            duration,
        } => Ok(format!(
            "frame:{}:{}",
            canonical_time(timestamp)?,
            canonical_time(duration)?
        )),
        EvaluationRequest::AudioSamples {
            timestamp,
            sample_rate,
            frames,
        } => Ok(format!(
            "audio:{}:rate={sample_rate}:frames={frames}",
            canonical_time(timestamp)?
        )),
        EvaluationRequest::Stream {
            start,
            end,
            max_items,
        } => Ok(format!(
            "stream:{}:{}:max={max_items}",
            encode_optional_time(start)?,
            encode_optional_time(end)?
        )),
    }
}

fn gcd(mut left: u128, mut right: u128) -> u128 {
    while right != 0 {
        let remainder = left % right;
        left = right;
        right = remainder;
    }
    left
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;

    use crate::TimeInterval;

    use super::*;

    fn time(ticks: i64, numerator: i64, denominator: u64) -> MediaTime {
        MediaTime {
            ticks,
            timebase: aevum_core::Rational {
                numerator,
                denominator,
            },
        }
    }

    fn scheduled(
        root_request_id: u64,
        origin_output_id: &str,
        request: EvaluationRequest,
    ) -> ScheduledNodeRequest {
        ScheduledNodeRequest {
            root_request_id,
            origin_output_id: origin_output_id.to_owned(),
            request,
        }
    }

    #[test]
    fn canonical_time_uses_reduced_exact_rational_seconds() {
        let first = time(24, 24, 1);
        let second = time(1, 1, 1);
        assert_eq!(canonical_time(&first).unwrap(), "1/1");
        assert_eq!(
            canonical_time(&first).unwrap(),
            canonical_time(&second).unwrap()
        );
    }

    #[test]
    fn canonical_request_preserves_request_kind_and_all_parameters() {
        let request = EvaluationRequest::AudioSamples {
            timestamp: time(48, 24, 1),
            sample_rate: 48_000,
            frames: 1_024,
        };
        assert_eq!(
            canonical_request(&request).unwrap(),
            "audio:2/1:rate=48000:frames=1024"
        );
    }

    #[test]
    fn canonical_time_distinguishes_negative_and_fractional_values() {
        assert_eq!(canonical_time(&time(-1, 24, 1)).unwrap(), "-1/24");
        assert_eq!(canonical_time(&time(2, 48, 1)).unwrap(), "1/24");
    }

    #[test]
    fn per_node_and_per_stream_scopes_use_their_declared_identities() {
        let request = scheduled(
            3,
            "output-a",
            EvaluationRequest::At {
                time: time(1, 24, 1),
            },
        );
        assert_eq!(
            resolve_scope_key(&StateScope::PerNode, "node-a", &request).unwrap(),
            KernelStateScopeKey::Node
        );
        assert_eq!(
            resolve_scope_key(&StateScope::PerStream, "node-a", &request).unwrap(),
            KernelStateScopeKey::Stream("output-a".to_owned())
        );
    }

    #[test]
    fn per_stream_scope_separates_root_output_lineages() {
        let first = scheduled(
            1,
            "output-a",
            EvaluationRequest::At {
                time: time(0, 24, 1),
            },
        );
        let second = scheduled(
            1,
            "output-b",
            EvaluationRequest::At {
                time: time(0, 24, 1),
            },
        );
        assert_ne!(
            resolve_scope_key(&StateScope::PerStream, "node-a", &first).unwrap(),
            resolve_scope_key(&StateScope::PerStream, "node-a", &second).unwrap()
        );
    }

    #[test]
    fn per_frame_scope_uses_exact_timestamp_independent_of_timebase() {
        let first = scheduled(
            1,
            "output-a",
            EvaluationRequest::Frame {
                timestamp: time(1, 24, 1),
                duration: time(1, 24, 1),
            },
        );
        let equivalent = scheduled(
            99,
            "output-b",
            EvaluationRequest::Frame {
                timestamp: time(2, 48, 1),
                duration: time(1, 24, 1),
            },
        );
        assert_eq!(
            resolve_scope_key(&StateScope::PerFrame, "node-a", &first).unwrap(),
            resolve_scope_key(&StateScope::PerFrame, "node-a", &equivalent).unwrap()
        );
    }

    #[test]
    fn per_request_scope_includes_lineage_and_complete_request_payload() {
        let first = scheduled(
            7,
            "output-a",
            EvaluationRequest::Interval {
                interval: TimeInterval::new(time(0, 24, 1), time(24, 24, 1)).unwrap(),
                max_items: NonZeroUsize::new(10).unwrap(),
            },
        );
        let different_limit = scheduled(
            7,
            "output-a",
            EvaluationRequest::Interval {
                interval: TimeInterval::new(time(0, 24, 1), time(24, 24, 1)).unwrap(),
                max_items: NonZeroUsize::new(11).unwrap(),
            },
        );
        let different_lineage = scheduled(8, "output-a", first.request.clone());
        let key = resolve_scope_key(&StateScope::PerRequest, "node-a", &first).unwrap();
        assert_ne!(
            key,
            resolve_scope_key(&StateScope::PerRequest, "node-a", &different_limit).unwrap()
        );
        assert_ne!(
            key,
            resolve_scope_key(&StateScope::PerRequest, "node-a", &different_lineage).unwrap()
        );
    }

    #[test]
    fn canonical_request_encodes_every_request_variant_and_optional_bounds() {
        let at = EvaluationRequest::At {
            time: time(3, 24, 1),
        };
        assert_eq!(canonical_request(&at).unwrap(), "at:1/8");

        let interval = EvaluationRequest::Interval {
            interval: TimeInterval::new(time(0, 24, 1), time(24, 24, 1)).unwrap(),
            max_items: NonZeroUsize::new(12).unwrap(),
        };
        assert_eq!(
            canonical_request(&interval).unwrap(),
            "interval:0/1:1/1:max=12"
        );

        let frame = EvaluationRequest::Frame {
            timestamp: time(2, 24, 1),
            duration: time(1, 24, 1),
        };
        assert_eq!(canonical_request(&frame).unwrap(), "frame:1/12:1/24");

        let audio = EvaluationRequest::AudioSamples {
            timestamp: time(48, 24, 1),
            sample_rate: 48_000,
            frames: 1_024,
        };
        assert_eq!(
            canonical_request(&audio).unwrap(),
            "audio:2/1:rate=48000:frames=1024"
        );

        let unbounded_stream = EvaluationRequest::Stream {
            start: None,
            end: None,
            max_items: NonZeroUsize::new(5).unwrap(),
        };
        assert_eq!(
            canonical_request(&unbounded_stream).unwrap(),
            "stream:none:none:max=5"
        );

        let bounded_stream = EvaluationRequest::Stream {
            start: Some(time(0, 24, 1)),
            end: Some(time(48, 24, 1)),
            max_items: NonZeroUsize::new(5).unwrap(),
        };
        assert_eq!(
            canonical_request(&bounded_stream).unwrap(),
            "stream:some:0/1:some:2/1:max=5"
        );
    }

    #[test]
    fn rejects_invalid_scope_request_combinations_and_empty_stream_identity() {
        let at = scheduled(
            1,
            "output-a",
            EvaluationRequest::At {
                time: time(0, 24, 1),
            },
        );
        assert_eq!(
            resolve_scope_key(&StateScope::PerFrame, "node-a", &at)
                .unwrap_err()
                .code,
            "state_scope_request_mismatch"
        );

        let empty_stream = scheduled(
            1,
            "  ",
            EvaluationRequest::At {
                time: time(0, 24, 1),
            },
        );
        assert_eq!(
            resolve_scope_key(&StateScope::PerStream, "node-a", &empty_stream)
                .unwrap_err()
                .code,
            "invalid_kernel_state_scope_key"
        );
    }

    #[test]
    fn rejects_invalid_rational_timestamp_before_building_identity() {
        let invalid = time(1, 0, 1);
        assert!(canonical_time(&invalid).is_err());
    }
}
