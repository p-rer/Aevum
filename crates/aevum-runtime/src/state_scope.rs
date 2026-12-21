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

    let key = match scope {
        StateScope::PerNode => KernelStateScopeKey::Node,
        StateScope::PerStream => {
            if scheduled.origin_output_id.trim().is_empty() {
                return Err(scope_error(
                    "invalid_kernel_state_scope_key",
                    "A per-stream request requires a non-empty root output identity.",
                    executor,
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
                    executor,
                    scheduled,
                ));
            };
            KernelStateScopeKey::Request(canonical_time(timestamp).map_err(|message| {
                scope_error(
                    "invalid_state_scope_time",
                    &message,
                    executor,
                    scheduled,
                )
            })?)
        }
        StateScope::PerRequest => KernelStateScopeKey::Request(format!(
            "root:{}:{}",
            scheduled.root_request_id,
            canonical_request(&scheduled.request).map_err(|message| {
                scope_error(
                    "invalid_state_scope_request",
                    &message,
                    executor,
                    scheduled,
                )
            })?
        )),
    };
    Ok(Some(key))
}

fn scope_error(
    code: &'static str,
    message: &str,
    executor: &KernelExecutor,
    scheduled: &ScheduledNodeRequest,
) -> KernelError {
    KernelError::new(code, message.to_owned())
        .with_execution_context(executor.node_id().to_owned(), scheduled.request.kind())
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
        EvaluationRequest::Interval { interval, max_items } => Ok(format!(
            "interval:{}:{}:max={}",
            canonical_time(&interval.start)?,
            canonical_time(&interval.end)?,
            max_items
        )),
        EvaluationRequest::Frame { timestamp, duration } => Ok(format!(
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
        EvaluationRequest::Stream { start, end, max_items } => Ok(format!(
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
    use super::*;

    #[test]
    fn canonical_time_uses_reduced_exact_rational_seconds() {
        let first = MediaTime {
            ticks: 24,
            timebase: aevum_core::Rational {
                numerator: 24,
                denominator: 1,
            },
        };
        let second = MediaTime {
            ticks: 1,
            timebase: aevum_core::Rational {
                numerator: 1,
                denominator: 1,
            },
        };
        assert_eq!(canonical_time(&first).unwrap(), "1/1");
        assert_eq!(canonical_time(&first).unwrap(), canonical_time(&second).unwrap());
    }

    #[test]
    fn canonical_request_preserves_request_kind_and_all_parameters() {
        let timestamp = MediaTime {
            ticks: 48,
            timebase: aevum_core::Rational { numerator: 24, denominator: 1 },
        };
        let request = EvaluationRequest::AudioSamples {
            timestamp,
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
        let negative = MediaTime {
            ticks: -1,
            timebase: aevum_core::Rational { numerator: 24, denominator: 1 },
        };
        let fractional = MediaTime {
            ticks: 2,
            timebase: aevum_core::Rational {
                numerator: 48,
                denominator: 1,
            },
        };
        assert_eq!(canonical_time(&negative).unwrap(), "-1/24");
        assert_eq!(canonical_time(&fractional).unwrap(), "1/24");
    }
}
