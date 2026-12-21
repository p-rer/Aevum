use aevum_core::{PortType, Rational};

use crate::{AudioBlock, BufferError, BufferView, GeometryBuffer, ImageFrame};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MediaTime {
    pub ticks: i64,
    pub timebase: Rational,
}

impl MediaTime {
    pub fn is_valid(&self) -> bool {
        self.timebase.is_positive()
    }
}

#[derive(Debug, Clone)]
pub struct VideoFrame {
    pub image: ImageFrame,
    pub timestamp: MediaTime,
    pub duration: MediaTime,
}

impl VideoFrame {
    pub fn new(
        image: ImageFrame,
        timestamp: MediaTime,
        duration: MediaTime,
    ) -> Result<Self, BufferError> {
        if !timestamp.is_valid() || !duration.is_valid() || duration.ticks <= 0 {
            return Err(BufferError {
                code: "invalid_video_timing",
                message: "Video timestamp and duration must use positive timebases; duration must be positive.".to_owned(),
            });
        }
        if timestamp.timebase != duration.timebase {
            return Err(BufferError {
                code: "incompatible_video_timebases",
                message: "Video timestamp and duration must use the same timebase.".to_owned(),
            });
        }
        Ok(Self {
            image,
            timestamp,
            duration,
        })
    }
}

#[derive(Debug, Clone)]
pub struct VectorScene {
    pub version: u32,
    pub commands: BufferView,
}

#[derive(Debug, Clone)]
pub struct CustomPayload {
    pub type_id: String,
    pub version: u32,
    pub buffer: BufferView,
}

#[derive(Debug, Clone)]
pub enum MediaValue {
    Image(ImageFrame),
    VideoFrame(VideoFrame),
    AudioBlock(AudioBlock),
    Geometry(GeometryBuffer),
    Mask(ImageFrame),
    VectorScene(VectorScene),
    Text(String),
    Event(BufferView),
    Custom(CustomPayload),
}

impl MediaValue {
    pub fn data_type(&self) -> PortType {
        match self {
            Self::Image(_) => PortType::Image,
            Self::VideoFrame(_) => PortType::Video,
            Self::AudioBlock(_) => PortType::Audio,
            Self::Geometry(_) => PortType::Geometry,
            Self::Mask(_) => PortType::Mask,
            Self::VectorScene(_) => PortType::Custom {
                id: "vector.scene".to_owned(),
                version: 1,
            },
            Self::Text(_) => PortType::Text,
            Self::Event(_) => PortType::Event,
            Self::Custom(payload) => PortType::Custom {
                id: payload.type_id.clone(),
                version: payload.version,
            },
        }
    }
}
