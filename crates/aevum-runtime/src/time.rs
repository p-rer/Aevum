use std::{cmp::Ordering, num::NonZeroUsize};

use aevum_core::Rational;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeError {
    pub code: &'static str,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaTime {
    pub ticks: i64,
    pub timebase: Rational,
}

impl MediaTime {
    pub fn is_valid(&self) -> bool {
        self.timebase.is_positive()
    }

    pub(crate) fn has_same_timebase(&self, other: &Self) -> bool {
        if !self.is_valid() || !other.is_valid() {
            return false;
        }
        u128::from(u64::try_from(self.timebase.numerator).expect("positive timebase"))
            * u128::from(other.timebase.denominator)
            == u128::from(u64::try_from(other.timebase.numerator).expect("positive timebase"))
                * u128::from(self.timebase.denominator)
    }

    /// Compares exact time values, even when their rational timebases differ.
    pub fn cmp_exact(&self, other: &Self) -> Result<Ordering, TimeError> {
        if !self.is_valid() || !other.is_valid() {
            return Err(invalid_time());
        }

        let left_negative = self.ticks < 0;
        let right_negative = other.ticks < 0;
        if left_negative != right_negative {
            return Ok(if left_negative {
                Ordering::Less
            } else {
                Ordering::Greater
            });
        }

        let left_numerator =
            u128::from(self.ticks.unsigned_abs()) * u128::from(self.timebase.denominator);
        let right_numerator =
            u128::from(other.ticks.unsigned_abs()) * u128::from(other.timebase.denominator);
        let left_denominator =
            u128::from(u64::try_from(self.timebase.numerator).expect("positive timebase"));
        let right_denominator =
            u128::from(u64::try_from(other.timebase.numerator).expect("positive timebase"));

        let ordering = compare_positive_fractions(
            left_numerator,
            left_denominator,
            right_numerator,
            right_denominator,
        );
        Ok(if left_negative {
            ordering.reverse()
        } else {
            ordering
        })
    }
}

fn compare_positive_fractions(
    mut left_numerator: u128,
    mut left_denominator: u128,
    mut right_numerator: u128,
    mut right_denominator: u128,
) -> Ordering {
    let mut reverse = false;
    loop {
        let left_quotient = left_numerator / left_denominator;
        let right_quotient = right_numerator / right_denominator;
        if left_quotient != right_quotient {
            let ordering = left_quotient.cmp(&right_quotient);
            return if reverse {
                ordering.reverse()
            } else {
                ordering
            };
        }

        let left_remainder = left_numerator % left_denominator;
        let right_remainder = right_numerator % right_denominator;
        match (left_remainder == 0, right_remainder == 0) {
            (true, true) => return Ordering::Equal,
            (true, false) => {
                return if reverse {
                    Ordering::Greater
                } else {
                    Ordering::Less
                };
            }
            (false, true) => {
                return if reverse {
                    Ordering::Less
                } else {
                    Ordering::Greater
                };
            }
            (false, false) => {
                left_numerator = left_denominator;
                left_denominator = left_remainder;
                right_numerator = right_denominator;
                right_denominator = right_remainder;
                reverse = !reverse;
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TimeInterval {
    pub start: MediaTime,
    pub end: MediaTime,
}

impl TimeInterval {
    pub fn new(start: MediaTime, end: MediaTime) -> Result<Self, TimeError> {
        if start.cmp_exact(&end)? != Ordering::Less {
            return Err(TimeError {
                code: "invalid_time_interval",
                message: "A time interval must have start strictly before end.".to_owned(),
            });
        }
        Ok(Self { start, end })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum EvaluationRequestKind {
    At,
    Interval,
    Frame,
    AudioSamples,
    Stream,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EvaluationRequest {
    At {
        time: MediaTime,
    },
    Interval {
        interval: TimeInterval,
        max_items: NonZeroUsize,
    },
    Frame {
        timestamp: MediaTime,
        duration: MediaTime,
    },
    AudioSamples {
        timestamp: MediaTime,
        sample_rate: u32,
        frames: u64,
    },
    Stream {
        start: Option<MediaTime>,
        end: Option<MediaTime>,
        max_items: NonZeroUsize,
    },
}

impl EvaluationRequest {
    pub fn kind(&self) -> EvaluationRequestKind {
        match self {
            Self::At { .. } => EvaluationRequestKind::At,
            Self::Interval { .. } => EvaluationRequestKind::Interval,
            Self::Frame { .. } => EvaluationRequestKind::Frame,
            Self::AudioSamples { .. } => EvaluationRequestKind::AudioSamples,
            Self::Stream { .. } => EvaluationRequestKind::Stream,
        }
    }

    pub fn validate(&self) -> Result<(), TimeError> {
        match self {
            Self::At { time } if !time.is_valid() => Err(invalid_time()),
            Self::Interval { interval, .. } => {
                TimeInterval::new(interval.start.clone(), interval.end.clone()).map(|_| ())
            }
            Self::Stream { start, end, .. } => {
                if start.as_ref().is_some_and(|time| !time.is_valid())
                    || end.as_ref().is_some_and(|time| !time.is_valid())
                {
                    return Err(TimeError {
                        code: "invalid_stream_request",
                        message: "Stream bounds must use positive rational timebases.".to_owned(),
                    });
                }
                if let (Some(start), Some(end)) = (start, end) {
                    TimeInterval::new(start.clone(), end.clone()).map_err(|error| TimeError {
                        code: "invalid_stream_request",
                        message: error.message,
                    })?;
                }
                Ok(())
            }
            Self::Frame {
                timestamp,
                duration,
            } => {
                if !timestamp.is_valid()
                    || !duration.is_valid()
                    || duration.ticks <= 0
                    || !timestamp.has_same_timebase(duration)
                {
                    return Err(TimeError {
                        code: "invalid_frame_request",
                        message: "Frame requests require a valid timestamp and positive duration in the same timebase."
                            .to_owned(),
                    });
                }
                Ok(())
            }
            Self::AudioSamples {
                timestamp,
                sample_rate,
                frames,
            } => {
                if !timestamp.is_valid() || *sample_rate == 0 || *frames == 0 {
                    return Err(TimeError {
                        code: "invalid_audio_request",
                        message: "Audio requests require a valid timestamp, positive sample rate, and positive frame count."
                            .to_owned(),
                    });
                }
                Ok(())
            }
            Self::At { .. } => Ok(()),
        }
    }
}

fn invalid_time() -> TimeError {
    TimeError {
        code: "invalid_media_time",
        message: "Media times require positive rational timebases.".to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn time(ticks: i64, numerator: i64, denominator: u64) -> MediaTime {
        MediaTime {
            ticks,
            timebase: Rational {
                numerator,
                denominator,
            },
        }
    }

    #[test]
    fn compares_equivalent_times_with_different_timebases() {
        assert_eq!(
            time(30, 30, 1).cmp_exact(&time(30, 60, 2)).unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn compares_distinct_rational_timebases_exactly() {
        assert_eq!(
            time(1, 30, 1).cmp_exact(&time(1, 24, 1)).unwrap(),
            Ordering::Less
        );
    }

    #[test]
    fn compares_exact_times_without_cross_multiplication_overflow() {
        let left = time(i64::MAX, i64::MAX, u64::MAX);
        let right = time(i64::MAX - 1, i64::MAX, u64::MAX);
        assert_eq!(left.cmp_exact(&right).unwrap(), Ordering::Greater);
    }

    #[test]
    fn compares_negative_and_zero_times() {
        assert_eq!(
            time(-1, 30, 1).cmp_exact(&time(0, 30, 1)).unwrap(),
            Ordering::Less
        );
        assert_eq!(
            time(-1, 30, 1).cmp_exact(&time(-2, 30, 1)).unwrap(),
            Ordering::Greater
        );
    }

    #[test]
    fn adjacent_intervals_share_a_boundary_without_overlap() {
        let first = TimeInterval::new(time(0, 30, 1), time(1, 30, 1)).unwrap();
        let second = TimeInterval::new(time(2, 60, 1), time(4, 60, 1)).unwrap();
        assert_eq!(first.end.cmp_exact(&second.start).unwrap(), Ordering::Equal);
    }

    #[test]
    fn interval_requires_positive_extent() {
        assert!(TimeInterval::new(time(0, 30, 1), time(1, 30, 1)).is_ok());
        assert_eq!(
            TimeInterval::new(time(1, 30, 1), time(1, 30, 1))
                .unwrap_err()
                .code,
            "invalid_time_interval"
        );
    }

    #[test]
    fn validates_frame_and_audio_requests() {
        let frame = EvaluationRequest::Frame {
            timestamp: time(0, 30, 1),
            duration: time(1, 30, 1),
        };
        assert!(frame.validate().is_ok());

        let mismatched_frame = EvaluationRequest::Frame {
            timestamp: time(0, 30, 1),
            duration: time(1, 24, 1),
        };
        assert_eq!(
            mismatched_frame.validate().unwrap_err().code,
            "invalid_frame_request"
        );

        let audio = EvaluationRequest::AudioSamples {
            timestamp: time(0, 48_000, 1),
            sample_rate: 48_000,
            frames: 512,
        };
        assert!(audio.validate().is_ok());

        let invalid_audio = EvaluationRequest::AudioSamples {
            timestamp: time(0, 48_000, 1),
            sample_rate: 0,
            frames: 512,
        };
        assert_eq!(
            invalid_audio.validate().unwrap_err().code,
            "invalid_audio_request"
        );
    }


    #[test]
    fn interval_and_stream_requests_have_explicit_output_bounds() {
        let interval = EvaluationRequest::Interval {
            interval: TimeInterval::new(time(0, 30, 1), time(30, 30, 1)).unwrap(),
            max_items: NonZeroUsize::new(12).unwrap(),
        };
        assert!(interval.validate().is_ok());

        let unbounded_stream = EvaluationRequest::Stream {
            start: None,
            end: None,
            max_items: NonZeroUsize::new(4).unwrap(),
        };
        assert!(unbounded_stream.validate().is_ok());

        let bounded_stream = EvaluationRequest::Stream {
            start: Some(time(0, 30, 1)),
            end: Some(time(30, 30, 1)),
            max_items: NonZeroUsize::new(4).unwrap(),
        };
        assert!(bounded_stream.validate().is_ok());

        let invalid_stream = EvaluationRequest::Stream {
            start: Some(time(30, 30, 1)),
            end: Some(time(0, 30, 1)),
            max_items: NonZeroUsize::new(4).unwrap(),
        };
        assert_eq!(
            invalid_stream.validate().unwrap_err().code,
            "invalid_stream_request"
        );
    }

    #[test]
    fn request_kind_is_stable_and_independent_of_request_values() {
        let request = EvaluationRequest::Frame {
            timestamp: time(12, 30, 1),
            duration: time(1, 30, 1),
        };
        assert_eq!(request.kind(), EvaluationRequestKind::Frame);
    }
}
