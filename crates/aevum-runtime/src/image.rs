use serde::Serialize;

use crate::{BufferError, BufferView};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PixelFormat {
    R8,
    Rg8,
    Rgb8,
    Rgba8,
    Rgba16Float,
    Rgba32Float,
    Nv12,
    P010,
    Yuv420p8,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum ColorPrimaries {
    Bt709,
    Bt2020,
    DisplayP3,
    AcesCg,
    Custom(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum TransferFunction {
    Linear,
    Srgb,
    Bt1886,
    Pq,
    Hlg,
    Custom(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum MatrixCoefficients {
    Identity,
    Bt601,
    Bt709,
    Bt2020Ncl,
    Custom(u32),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ColorRange {
    Full,
    Limited,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColorEncoding {
    pub primaries: ColorPrimaries,
    pub transfer: TransferFunction,
    pub matrix: MatrixCoefficients,
    pub range: ColorRange,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AlphaMode {
    None,
    Straight,
    Premultiplied,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImageDescriptor {
    pub width: u32,
    pub height: u32,
    pub pixel_format: PixelFormat,
    pub color: ColorEncoding,
    pub alpha_mode: AlphaMode,
}

#[derive(Debug, Clone)]
pub struct ImagePlane {
    pub buffer: BufferView,
    pub width: u32,
    pub height: u32,
    pub row_stride: u64,
    pub pixel_stride: u32,
}

#[derive(Debug, Clone)]
pub struct ImageFrame {
    descriptor: ImageDescriptor,
    planes: Vec<ImagePlane>,
}

#[derive(Debug, Clone, Copy)]
struct PlaneSpec {
    horizontal_subsampling: u32,
    vertical_subsampling: u32,
    channels: u32,
    bytes_per_channel: u32,
}

impl PixelFormat {
    fn plane_specs(self) -> Vec<PlaneSpec> {
        let plane =
            |horizontal_subsampling, vertical_subsampling, channels, bytes_per_channel| PlaneSpec {
                horizontal_subsampling,
                vertical_subsampling,
                channels,
                bytes_per_channel,
            };
        match self {
            Self::R8 => vec![plane(1, 1, 1, 1)],
            Self::Rg8 => vec![plane(1, 1, 2, 1)],
            Self::Rgb8 => vec![plane(1, 1, 3, 1)],
            Self::Rgba8 => vec![plane(1, 1, 4, 1)],
            Self::Rgba16Float => vec![plane(1, 1, 4, 2)],
            Self::Rgba32Float => vec![plane(1, 1, 4, 4)],
            Self::Nv12 => vec![plane(1, 1, 1, 1), plane(2, 2, 2, 1)],
            Self::P010 => vec![plane(1, 1, 1, 2), plane(2, 2, 2, 2)],
            Self::Yuv420p8 => vec![plane(1, 1, 1, 1), plane(2, 2, 1, 1), plane(2, 2, 1, 1)],
        }
    }

    fn has_alpha(self) -> bool {
        matches!(self, Self::Rgba8 | Self::Rgba16Float | Self::Rgba32Float)
    }

    fn is_yuv(self) -> bool {
        matches!(self, Self::Nv12 | Self::P010 | Self::Yuv420p8)
    }
}

impl ImageFrame {
    pub fn new(descriptor: ImageDescriptor, planes: Vec<ImagePlane>) -> Result<Self, BufferError> {
        if descriptor.width == 0 || descriptor.height == 0 {
            return Err(BufferError {
                code: "invalid_image_dimensions",
                message: "Image width and height must be positive.".to_owned(),
            });
        }

        if descriptor.pixel_format.has_alpha() == matches!(descriptor.alpha_mode, AlphaMode::None) {
            return Err(BufferError {
                code: "invalid_alpha_mode",
                message: "Alpha mode must agree with whether the pixel format contains alpha."
                    .to_owned(),
            });
        }

        let expected_matrix = if descriptor.pixel_format.is_yuv() {
            !matches!(descriptor.color.matrix, MatrixCoefficients::Identity)
        } else {
            matches!(descriptor.color.matrix, MatrixCoefficients::Identity)
        };
        if !expected_matrix {
            return Err(BufferError {
                code: "invalid_color_matrix",
                message: "Color matrix coefficients do not match the pixel format.".to_owned(),
            });
        }

        let specs = descriptor.pixel_format.plane_specs();
        if planes.len() != specs.len() {
            return Err(BufferError {
                code: "invalid_plane_count",
                message: format!(
                    "Pixel format {:?} requires {} planes, got {}.",
                    descriptor.pixel_format,
                    specs.len(),
                    planes.len()
                ),
            });
        }

        for (index, (plane, spec)) in planes.iter().zip(specs).enumerate() {
            let expected_width = div_ceil(descriptor.width, spec.horizontal_subsampling);
            let expected_height = div_ceil(descriptor.height, spec.vertical_subsampling);
            let minimum_pixel_stride = spec.channels * spec.bytes_per_channel;
            if plane.width != expected_width
                || plane.height != expected_height
                || plane.pixel_stride < minimum_pixel_stride
            {
                return Err(BufferError {
                    code: "invalid_image_plane_layout",
                    message: format!(
                        "Plane {index} has dimensions/stride {}x{} / {}, expected {}x{} and pixel stride at least {}.",
                        plane.width,
                        plane.height,
                        plane.pixel_stride,
                        expected_width,
                        expected_height,
                        minimum_pixel_stride
                    ),
                });
            }
            let minimum_row_stride = u64::from(plane.width - 1)
                .checked_mul(u64::from(plane.pixel_stride))
                .and_then(|length| length.checked_add(u64::from(minimum_pixel_stride)))
                .ok_or_else(|| BufferError {
                    code: "image_plane_size_overflow",
                    message: format!("Plane {index} row size overflows u64."),
                })?;
            if plane.row_stride < minimum_row_stride {
                return Err(BufferError {
                    code: "invalid_image_row_stride",
                    message: format!(
                        "Plane {index} row stride {} is smaller than required {}.",
                        plane.row_stride, minimum_row_stride
                    ),
                });
            }
            let required_length = plane
                .row_stride
                .checked_mul(u64::from(plane.height - 1))
                .and_then(|length| length.checked_add(minimum_row_stride))
                .ok_or_else(|| BufferError {
                    code: "image_plane_size_overflow",
                    message: format!("Plane {index} byte size overflows u64."),
                })?;
            if plane.buffer.byte_len() < required_length {
                return Err(BufferError {
                    code: "image_plane_buffer_too_small",
                    message: format!(
                        "Plane {index} buffer has {} bytes, requires at least {}.",
                        plane.buffer.byte_len(),
                        required_length
                    ),
                });
            }
        }

        Ok(Self { descriptor, planes })
    }

    pub fn descriptor(&self) -> &ImageDescriptor {
        &self.descriptor
    }

    pub fn planes(&self) -> &[ImagePlane] {
        &self.planes
    }
}

fn div_ceil(value: u32, divisor: u32) -> u32 {
    value / divisor + if value % divisor == 0 { 0 } else { 1 }
}
