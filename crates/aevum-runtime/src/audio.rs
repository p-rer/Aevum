use serde::Serialize;

use crate::{BufferError, BufferView, MediaTime};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AudioSampleFormat {
    F32,
    F64,
    I16,
    I24,
    I32,
}

impl AudioSampleFormat {
    pub fn bytes_per_sample(self) -> u64 {
        match self {
            Self::F32 | Self::I32 => 4,
            Self::F64 => 8,
            Self::I16 => 2,
            Self::I24 => 3,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum AudioChannelLayout {
    Mono,
    Stereo,
    Surround51,
    Surround71,
    Discrete(u16),
}

impl AudioChannelLayout {
    pub fn channel_count(self) -> u16 {
        match self {
            Self::Mono => 1,
            Self::Stereo => 2,
            Self::Surround51 => 6,
            Self::Surround71 => 8,
            Self::Discrete(channels) => channels,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AudioDescriptor {
    pub sample_rate: u32,
    pub channel_layout: AudioChannelLayout,
    pub sample_format: AudioSampleFormat,
    pub interleaved: bool,
}

#[derive(Debug, Clone)]
pub struct AudioBlock {
    descriptor: AudioDescriptor,
    frames: u64,
    timestamp: MediaTime,
    planes: Vec<BufferView>,
}

impl AudioBlock {
    pub fn new(
        descriptor: AudioDescriptor,
        frames: u64,
        timestamp: MediaTime,
        planes: Vec<BufferView>,
    ) -> Result<Self, BufferError> {
        let channels = u64::from(descriptor.channel_layout.channel_count());
        if descriptor.sample_rate == 0 || channels == 0 || frames == 0 {
            return Err(BufferError {
                code: "invalid_audio_dimensions",
                message: "Audio sample rate, channel count, and frame count must be positive."
                    .to_owned(),
            });
        }
        if !timestamp.is_valid() {
            return Err(BufferError {
                code: "invalid_audio_timestamp",
                message: "Audio timestamp must use a positive timebase.".to_owned(),
            });
        }

        let expected_planes = if descriptor.interleaved {
            1
        } else {
            usize::from(descriptor.channel_layout.channel_count())
        };
        if planes.len() != expected_planes {
            return Err(BufferError {
                code: "invalid_audio_plane_count",
                message: format!(
                    "Audio layout requires {expected_planes} planes, got {}.",
                    planes.len()
                ),
            });
        }

        let samples_per_plane = if descriptor.interleaved {
            frames.checked_mul(channels)
        } else {
            Some(frames)
        }
        .ok_or_else(|| BufferError {
            code: "audio_buffer_size_overflow",
            message: "Audio sample count overflows u64.".to_owned(),
        })?;
        let required_bytes = samples_per_plane
            .checked_mul(descriptor.sample_format.bytes_per_sample())
            .ok_or_else(|| BufferError {
                code: "audio_buffer_size_overflow",
                message: "Audio byte size overflows u64.".to_owned(),
            })?;
        for (index, plane) in planes.iter().enumerate() {
            if plane.byte_len() < required_bytes {
                return Err(BufferError {
                    code: "audio_plane_buffer_too_small",
                    message: format!(
                        "Audio plane {index} has {} bytes, requires at least {required_bytes}.",
                        plane.byte_len()
                    ),
                });
            }
        }

        Ok(Self {
            descriptor,
            frames,
            timestamp,
            planes,
        })
    }

    pub fn descriptor(&self) -> AudioDescriptor {
        self.descriptor
    }

    pub fn frames(&self) -> u64 {
        self.frames
    }

    pub fn timestamp(&self) -> &MediaTime {
        &self.timestamp
    }

    pub fn planes(&self) -> &[BufferView] {
        &self.planes
    }
}
