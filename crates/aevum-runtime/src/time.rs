use std::{cmp::Ordering, num::NonZeroUsize};

use aevum_core::{Rational, TemporalWindow};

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

    /// Expands this half-open interval by a temporal window measured in project-timebase ticks.
    pub fn expand_by(
        &self,
        window: TemporalWindow,
        project_timebase: &Rational,
    ) -> Result<Self, TimeError> {
        Self::new(self.start.clone(), self.end.clone())?;
        if window == TemporalWindow::default() {
            return Ok(self.clone());
        }
        if !project_timebase.is_positive() {
            return Err(invalid_time());
        }

        let start = if window.lookback_ticks == 0 {
            self.start.clone()
        } else {
            let lookback = ExactTime::from_ticks(window.lookback_ticks, project_timebase)?;
            ExactTime::from_media_time(&self.start)?
                .checked_sub(lookback)?
                .to_media_time()?
        };
        let end = if window.lookahead_ticks == 0 {
            self.end.clone()
        } else {
            let lookahead = ExactTime::from_ticks(window.lookahead_ticks, project_timebase)?;
            ExactTime::from_media_time(&self.end)?
                .checked_add(lookahead)?
                .to_media_time()?
        };

        Self::new(start, end)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExactTime {
    numerator: i128,
    denominator: u128,
}

impl ExactTime {
    fn new(numerator: i128, denominator: u128) -> Result<Self, TimeError> {
        if denominator == 0 {
            return Err(invalid_time());
        }
        let divisor = greatest_common_divisor(numerator.unsigned_abs(), denominator);
        let divisor = i128::try_from(divisor).map_err(|_| arithmetic_overflow())?;
        Ok(Self {
            numerator: numerator / divisor,
            denominator: denominator / u128::try_from(divisor).expect("positive divisor"),
        })
    }

    fn from_ticks(ticks: u64, timebase: &Rational) -> Result<Self, TimeError> {
        if !timebase.is_positive() {
            return Err(invalid_time());
        }
        let numerator = i128::from(ticks)
            .checked_mul(i128::from(timebase.denominator))
            .ok_or_else(arithmetic_overflow)?;
        let denominator = u128::try_from(timebase.numerator).expect("positive timebase numerator");
        Self::new(numerator, denominator)
    }

    fn from_media_time(time: &MediaTime) -> Result<Self, TimeError> {
        if !time.is_valid() {
            return Err(invalid_time());
        }
        let numerator = i128::from(time.ticks)
            .checked_mul(i128::from(time.timebase.denominator))
            .ok_or_else(arithmetic_overflow)?;
        let denominator =
            u128::try_from(time.timebase.numerator).expect("positive timebase numerator");
        Self::new(numerator, denominator)
    }

    fn checked_add(self, other: Self) -> Result<Self, TimeError> {
        let common = greatest_common_divisor(self.denominator, other.denominator);
        let left_factor = other.denominator / common;
        let right_factor = self.denominator / common;
        let left_factor = i128::try_from(left_factor).map_err(|_| arithmetic_overflow())?;
        let right_factor = i128::try_from(right_factor).map_err(|_| arithmetic_overflow())?;
        let left = self
            .numerator
            .checked_mul(left_factor)
            .ok_or_else(arithmetic_overflow)?;
        let right = other
            .numerator
            .checked_mul(right_factor)
            .ok_or_else(arithmetic_overflow)?;
        let numerator = left.checked_add(right).ok_or_else(arithmetic_overflow)?;
        let denominator = self
            .denominator
            .checked_mul(u128::try_from(left_factor).expect("positive factor"))
            .ok_or_else(arithmetic_overflow)?;
        Self::new(numerator, denominator)
    }

    fn checked_sub(self, other: Self) -> Result<Self, TimeError> {
        let common = greatest_common_divisor(self.denominator, other.denominator);
        let left_factor = other.denominator / common;
        let right_factor = self.denominator / common;
        let left_factor = i128::try_from(left_factor).map_err(|_| arithmetic_overflow())?;
        let right_factor = i128::try_from(right_factor).map_err(|_| arithmetic_overflow())?;
        let left = self
            .numerator
            .checked_mul(left_factor)
            .ok_or_else(arithmetic_overflow)?;
        let right = other
            .numerator
            .checked_mul(right_factor)
            .ok_or_else(arithmetic_overflow)?;
        let numerator = left.checked_sub(right).ok_or_else(arithmetic_overflow)?;
        let denominator = self
            .denominator
            .checked_mul(u128::try_from(left_factor).expect("positive factor"))
            .ok_or_else(arithmetic_overflow)?;
        Self::new(numerator, denominator)
    }

    fn to_media_time(self) -> Result<MediaTime, TimeError> {
        if self.numerator == 0 {
            return Ok(MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 1,
                    denominator: 1,
                },
            });
        }

        let numerator = u64::try_from(self.numerator.unsigned_abs())
            .map_err(|_| time_representation_overflow())?;
        let denominator =
            i64::try_from(self.denominator).map_err(|_| time_representation_overflow())?;
        Ok(MediaTime {
            ticks: if self.numerator < 0 { -1 } else { 1 },
            timebase: Rational {
                numerator: denominator,
                denominator: numerator,
            },
        })
    }
}

fn greatest_common_divisor(mut left: u128, mut right: u128) -> u128 {
    while right != 0 {
        let remainder = left % right;
        left = right;
        right = remainder;
    }
    left.max(1)
}

fn arithmetic_overflow() -> TimeError {
    TimeError {
        code: "time_arithmetic_overflow",
        message: "Exact temporal-window arithmetic exceeded the supported integer range."
            .to_owned(),
    }
}

fn time_representation_overflow() -> TimeError {
    TimeError {
        code: "time_representation_overflow",
        message: "The exact temporal-window boundary cannot be encoded in the canonical MediaTime representation within its integer field ranges."
            .to_owned(),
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
pub enum TemporalDemand {
    Point {
        time: MediaTime,
    },
    Interval {
        interval: TimeInterval,
    },
    Stream {
        start: Option<MediaTime>,
        end: Option<MediaTime>,
    },
    /// Exact union of demands that cannot be represented by one half-open interval.
    Union {
        demands: Vec<TemporalDemand>,
    },
}

impl TemporalDemand {
    /// Expands this demand by a node's temporal window using the project's exact timebase.
    pub fn expand_by(
        &self,
        window: TemporalWindow,
        project_timebase: &Rational,
    ) -> Result<Self, TimeError> {
        if !project_timebase.is_positive() {
            return Err(invalid_time());
        }
        match self {
            Self::Point { time } if window == TemporalWindow::default() => {
                if !time.is_valid() {
                    return Err(invalid_time());
                }
                Ok(self.clone())
            }
            Self::Point { time } => {
                let start =
                    expand_time_bound(Some(time), window.lookback_ticks, project_timebase, true)?
                        .expect("point demand has a start time");
                let end =
                    expand_time_bound(Some(time), window.lookahead_ticks, project_timebase, false)?
                        .expect("point demand has an end time");
                let interval = TimeInterval::new(start, end)?;
                if window.lookahead_ticks == 0 {
                    Ok(Self::Union {
                        demands: vec![
                            Self::Interval { interval },
                            Self::Point { time: time.clone() },
                        ],
                    })
                } else {
                    Ok(Self::Interval { interval })
                }
            }
            Self::Interval { interval } => Ok(Self::Interval {
                interval: interval.expand_by(window, project_timebase)?,
            }),
            Self::Stream { start, end } => {
                if start.as_ref().is_some_and(|time| !time.is_valid())
                    || end.as_ref().is_some_and(|time| !time.is_valid())
                {
                    return Err(invalid_time());
                }
                let start = expand_time_bound(
                    start.as_ref(),
                    window.lookback_ticks,
                    project_timebase,
                    true,
                )?;
                let end = expand_time_bound(
                    end.as_ref(),
                    window.lookahead_ticks,
                    project_timebase,
                    false,
                )?;
                if let (Some(start), Some(end)) = (&start, &end) {
                    TimeInterval::new(start.clone(), end.clone())?;
                }
                Ok(Self::Stream { start, end })
            }
            Self::Union { demands } => {
                if demands.is_empty() {
                    return Err(TimeError {
                        code: "empty_temporal_demand_union",
                        message: "A temporal-demand union must contain at least one demand."
                            .to_owned(),
                    });
                }
                let mut expanded = Vec::with_capacity(demands.len());
                for demand in demands {
                    match demand.expand_by(window, project_timebase)? {
                        Self::Union { demands } => expanded.extend(demands),
                        demand => expanded.push(demand),
                    }
                }
                Ok(Self::Union { demands: expanded })
            }
        }
    }

    /// Merges overlapping or adjacent finite intervals, or identical point/stream/union demands.
    /// Distinct request kinds are kept separate so demand aggregation cannot change semantics.
    /// The scheduler flattens unions before inserting their individual demands.
    pub fn merge_if_compatible(&self, other: &Self) -> Result<Option<Self>, TimeError> {
        match (self, other) {
            (Self::Point { time: left }, Self::Point { time: right })
                if left.cmp_exact(right)? == Ordering::Equal =>
            {
                Ok(Some(self.clone()))
            }
            (Self::Interval { interval: left }, Self::Interval { interval: right }) => {
                let overlaps = left.end.cmp_exact(&right.start)? != Ordering::Less
                    && right.end.cmp_exact(&left.start)? != Ordering::Less;
                if !overlaps {
                    return Ok(None);
                }
                let start = if left.start.cmp_exact(&right.start)? == Ordering::Greater {
                    right.start.clone()
                } else {
                    left.start.clone()
                };
                let end = if left.end.cmp_exact(&right.end)? == Ordering::Less {
                    right.end.clone()
                } else {
                    left.end.clone()
                };
                Ok(Some(Self::Interval {
                    interval: TimeInterval::new(start, end)?,
                }))
            }
            (Self::Stream { .. }, Self::Stream { .. }) if self == other => Ok(Some(self.clone())),
            (Self::Union { .. }, Self::Union { .. }) if self == other => Ok(Some(self.clone())),
            _ => Ok(None),
        }
    }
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

    /// Derives the temporal extent requested at this node and applies its temporal window.
    ///
    /// Output-item limits remain part of the original request and are enforced by the executor.
    pub fn temporal_demand(
        &self,
        window: TemporalWindow,
        project_timebase: &Rational,
    ) -> Result<TemporalDemand, TimeError> {
        self.validate()?;

        let demand = match self {
            Self::At { time } => TemporalDemand::Point { time: time.clone() },
            Self::Interval { interval, .. } => TemporalDemand::Interval {
                interval: interval.clone(),
            },
            Self::Frame {
                timestamp,
                duration,
            } => TemporalDemand::Interval {
                interval: frame_interval(timestamp, duration)?,
            },
            Self::AudioSamples {
                timestamp,
                sample_rate,
                frames,
            } => TemporalDemand::Interval {
                interval: audio_interval(timestamp, *sample_rate, *frames)?,
            },
            Self::Stream { start, end, .. } => TemporalDemand::Stream {
                start: start.clone(),
                end: end.clone(),
            },
        };

        // Validate the project timebase even when the current node has no temporal window.
        if !project_timebase.is_positive() {
            return Err(invalid_time());
        }
        demand.expand_by(window, project_timebase)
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

fn frame_interval(timestamp: &MediaTime, duration: &MediaTime) -> Result<TimeInterval, TimeError> {
    let end = if let Some(end_ticks) = timestamp.ticks.checked_add(duration.ticks) {
        MediaTime {
            ticks: end_ticks,
            timebase: timestamp.timebase.clone(),
        }
    } else {
        ExactTime::from_media_time(timestamp)?
            .checked_add(ExactTime::from_media_time(duration)?)?
            .to_media_time()?
    };
    TimeInterval::new(timestamp.clone(), end)
}

fn audio_interval(
    timestamp: &MediaTime,
    sample_rate: u32,
    frames: u64,
) -> Result<TimeInterval, TimeError> {
    let sample_timebase = Rational {
        numerator: i64::from(sample_rate),
        denominator: 1,
    };
    let sample_time = MediaTime {
        ticks: 0,
        timebase: sample_timebase.clone(),
    };
    if timestamp.has_same_timebase(&sample_time) {
        if let Ok(frame_ticks) = i64::try_from(frames) {
            if let Some(end_ticks) = timestamp.ticks.checked_add(frame_ticks) {
                return TimeInterval::new(
                    timestamp.clone(),
                    MediaTime {
                        ticks: end_ticks,
                        timebase: timestamp.timebase.clone(),
                    },
                );
            }
        }
    }

    let duration = ExactTime::from_ticks(frames, &sample_timebase)?;
    interval_from_duration(timestamp, duration)
}

fn interval_from_duration(
    start: &MediaTime,
    duration: ExactTime,
) -> Result<TimeInterval, TimeError> {
    let end = ExactTime::from_media_time(start)?
        .checked_add(duration)?
        .to_media_time()?;
    TimeInterval::new(start.clone(), end)
}

fn expand_time_bound(
    time: Option<&MediaTime>,
    ticks: u64,
    project_timebase: &Rational,
    subtract: bool,
) -> Result<Option<MediaTime>, TimeError> {
    let Some(time) = time else {
        return Ok(None);
    };
    if ticks == 0 {
        return Ok(Some(time.clone()));
    }

    let value = ExactTime::from_media_time(time)?;
    let offset = ExactTime::from_ticks(ticks, project_timebase)?;
    let expanded = if subtract {
        value.checked_sub(offset)?
    } else {
        value.checked_add(offset)?
    };
    Ok(Some(expanded.to_media_time()?))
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
    fn expands_temporal_windows_exactly_across_timebases() {
        let interval = TimeInterval::new(time(1, 24, 1), time(2, 30, 1)).unwrap();
        let expanded = interval
            .expand_by(
                TemporalWindow {
                    lookback_ticks: 1,
                    lookahead_ticks: 2,
                },
                &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            )
            .unwrap();

        assert_eq!(
            expanded.start.cmp_exact(&time(1, 120, 1)).unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            expanded.end.cmp_exact(&time(2, 15, 1)).unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn temporal_window_expansion_can_cross_zero() {
        let interval = TimeInterval::new(time(0, 30, 1), time(1, 30, 1)).unwrap();
        let expanded = interval
            .expand_by(
                TemporalWindow {
                    lookback_ticks: 5,
                    lookahead_ticks: 0,
                },
                &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            )
            .unwrap();

        assert_eq!(
            expanded.start.cmp_exact(&time(-5, 30, 1)).unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn zero_temporal_window_still_validates_the_interval() {
        let invalid = TimeInterval {
            start: time(1, 30, 1),
            end: time(1, 30, 1),
        };
        assert_eq!(
            invalid
                .expand_by(
                    TemporalWindow::default(),
                    &Rational {
                        numerator: 30,
                        denominator: 1,
                    },
                )
                .unwrap_err()
                .code,
            "invalid_time_interval"
        );
    }

    #[test]
    fn temporal_window_expansion_reports_arithmetic_overflow() {
        let interval = TimeInterval::new(time(0, 1, 1), time(1, 1, 1)).unwrap();
        let error = interval
            .expand_by(
                TemporalWindow {
                    lookback_ticks: u64::MAX,
                    lookahead_ticks: 0,
                },
                &Rational {
                    numerator: 1,
                    denominator: u64::MAX,
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "time_arithmetic_overflow");
    }

    #[test]
    fn temporal_window_expansion_reports_unrepresentable_boundaries() {
        let interval = TimeInterval::new(time(0, i64::MAX, 1), time(1, i64::MAX, 1)).unwrap();
        let error = interval
            .expand_by(
                TemporalWindow {
                    lookback_ticks: 0,
                    lookahead_ticks: 1,
                },
                &Rational {
                    numerator: i64::MAX,
                    denominator: u64::MAX,
                },
            )
            .unwrap_err();
        assert_eq!(error.code, "time_representation_overflow");
    }

    #[test]
    fn derives_point_demand_when_no_temporal_window_is_declared() {
        let request = EvaluationRequest::At {
            time: time(12, 30, 1),
        };
        let demand = request
            .temporal_demand(
                TemporalWindow::default(),
                &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            )
            .unwrap();

        assert_eq!(
            demand,
            TemporalDemand::Point {
                time: time(12, 30, 1)
            }
        );
    }

    #[test]
    fn expands_point_demand_to_a_finite_interval() {
        let request = EvaluationRequest::At {
            time: time(10, 30, 1),
        };
        let demand = request
            .temporal_demand(
                TemporalWindow {
                    lookback_ticks: 1,
                    lookahead_ticks: 2,
                },
                &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            )
            .unwrap();

        let TemporalDemand::Interval { interval } = demand else {
            panic!("A point with a non-zero temporal window must demand an interval.");
        };
        assert_eq!(
            interval.start.cmp_exact(&time(9, 30, 1)).unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            interval.end.cmp_exact(&time(12, 30, 1)).unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn lookback_only_point_demand_preserves_the_requested_instant() {
        let request = EvaluationRequest::At {
            time: time(1, 3, 1),
        };
        let demand = request
            .temporal_demand(
                TemporalWindow {
                    lookback_ticks: 2,
                    lookahead_ticks: 0,
                },
                &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            )
            .unwrap();

        let TemporalDemand::Union { demands } = demand else {
            panic!("A lookback-only point demand must preserve both its interval and point.");
        };
        assert_eq!(demands.len(), 2);
        assert!(demands.iter().any(|demand| matches!(
            demand,
            TemporalDemand::Point { time: value }
                if value.cmp_exact(&time(10, 30, 1)).unwrap() == Ordering::Equal
        )));
        let interval = demands
            .iter()
            .find_map(|demand| match demand {
                TemporalDemand::Interval { interval } => Some(interval),
                _ => None,
            })
            .expect("lookback demand should contain a finite interval");
        assert_eq!(
            interval.start.cmp_exact(&time(8, 30, 1)).unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            interval.end.cmp_exact(&time(10, 30, 1)).unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn lookahead_only_point_demand_includes_the_requested_instant_in_interval() {
        let request = EvaluationRequest::At {
            time: time(10, 30, 1),
        };
        let demand = request
            .temporal_demand(
                TemporalWindow {
                    lookback_ticks: 0,
                    lookahead_ticks: 2,
                },
                &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            )
            .unwrap();

        let TemporalDemand::Interval { interval } = demand else {
            panic!("A lookahead-only point demand must produce a finite interval.");
        };
        assert_eq!(
            interval.start.cmp_exact(&time(10, 30, 1)).unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            interval.end.cmp_exact(&time(12, 30, 1)).unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn derives_frame_demand_from_timestamp_and_duration_before_expansion() {
        let request = EvaluationRequest::Frame {
            timestamp: time(1, 24, 1),
            duration: time(1, 24, 1),
        };
        let demand = request
            .temporal_demand(
                TemporalWindow {
                    lookback_ticks: 1,
                    lookahead_ticks: 2,
                },
                &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            )
            .unwrap();

        let TemporalDemand::Interval { interval } = demand else {
            panic!("A frame request must produce an interval demand.");
        };
        assert_eq!(
            interval.start.cmp_exact(&time(1, 120, 1)).unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            interval.end.cmp_exact(&time(3, 20, 1)).unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn frame_demand_preserves_its_timebase_when_tick_addition_fits() {
        let request = EvaluationRequest::Frame {
            timestamp: time(i64::MAX - 2, i64::MAX, u64::MAX),
            duration: time(1, i64::MAX, u64::MAX),
        };
        let demand = request
            .temporal_demand(
                TemporalWindow::default(),
                &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            )
            .unwrap();

        assert_eq!(
            demand,
            TemporalDemand::Interval {
                interval: TimeInterval::new(
                    time(i64::MAX - 2, i64::MAX, u64::MAX),
                    time(i64::MAX - 1, i64::MAX, u64::MAX),
                )
                .unwrap(),
            }
        );
    }

    #[test]
    fn frame_demand_reencodes_exactly_when_native_tick_addition_overflows() {
        let request = EvaluationRequest::Frame {
            timestamp: time(i64::MAX, 30, 1),
            duration: time(1, 30, 1),
        };
        let demand = request
            .temporal_demand(
                TemporalWindow::default(),
                &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            )
            .unwrap();

        let TemporalDemand::Interval { interval } = demand else {
            panic!("A frame request must produce an interval demand.");
        };
        assert_eq!(
            interval
                .end
                .cmp_exact(&time(1, 30, i64::MAX as u64 + 1))
                .unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn derives_audio_demand_using_sample_count_and_sample_rate_exactly() {
        let request = EvaluationRequest::AudioSamples {
            timestamp: time(0, 48_000, 1),
            sample_rate: 48_000,
            frames: 512,
        };
        let demand = request
            .temporal_demand(
                TemporalWindow {
                    lookback_ticks: 480,
                    lookahead_ticks: 960,
                },
                &Rational {
                    numerator: 48_000,
                    denominator: 1,
                },
            )
            .unwrap();

        let TemporalDemand::Interval { interval } = demand else {
            panic!("An audio block request must produce an interval demand.");
        };
        assert_eq!(
            interval.start.cmp_exact(&time(-1, 100, 1)).unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            interval.end.cmp_exact(&time(23, 750, 1)).unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn audio_demand_combines_sample_duration_with_a_different_timestamp_timebase() {
        let request = EvaluationRequest::AudioSamples {
            timestamp: time(1, 30, 1),
            sample_rate: 48_000,
            frames: 512,
        };
        let demand = request
            .temporal_demand(
                TemporalWindow::default(),
                &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            )
            .unwrap();

        let TemporalDemand::Interval { interval } = demand else {
            panic!("An audio block request must produce an interval demand.");
        };
        assert_eq!(
            interval.start.cmp_exact(&time(1, 30, 1)).unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            interval.end.cmp_exact(&time(11, 250, 1)).unwrap(),
            Ordering::Equal
        );
    }

    #[test]
    fn expands_only_present_stream_bounds() {
        let request = EvaluationRequest::Stream {
            start: Some(time(0, 30, 1)),
            end: None,
            max_items: NonZeroUsize::new(8).unwrap(),
        };
        let demand = request
            .temporal_demand(
                TemporalWindow {
                    lookback_ticks: 3,
                    lookahead_ticks: 6,
                },
                &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            )
            .unwrap();

        let TemporalDemand::Stream { start, end } = demand else {
            panic!("A stream request must produce a stream demand.");
        };
        assert_eq!(
            start.unwrap().cmp_exact(&time(-3, 30, 1)).unwrap(),
            Ordering::Equal
        );
        assert!(end.is_none());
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
