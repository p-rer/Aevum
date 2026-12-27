use std::{
    future::Future,
    sync::Arc,
    task::{Context, Poll, Waker},
};

use crate::{
    AlphaMode, AttributeSemantic, AudioBlock, AudioChannelLayout, AudioDescriptor,
    AudioSampleFormat, BackendResource, BackendResourceFuture, Buffer, BufferError, BufferView,
    CancellationToken, ColorEncoding, ColorPrimaries, ColorRange, ComponentFormat, CustomPayload,
    GeometryAttribute, GeometryBuffer, ImageDescriptor, ImageFrame, ImagePlane, IndexBuffer,
    IndexFormat, MatrixCoefficients, MediaTime, MediaValue, PixelFormat, PrimitiveTopology,
    TransferFunction, VectorScene, VideoFrame,
};
use aevum_core::{PortType, Rational};

fn rgb_descriptor(width: u32, height: u32) -> ImageDescriptor {
    ImageDescriptor {
        width,
        height,
        pixel_format: PixelFormat::Rgba8,
        color: ColorEncoding {
            primaries: ColorPrimaries::Bt709,
            transfer: TransferFunction::Srgb,
            matrix: MatrixCoefficients::Identity,
            range: ColorRange::Full,
        },
        alpha_mode: AlphaMode::Straight,
    }
}

fn cpu_view(bytes: Vec<u8>) -> BufferView {
    let buffer = Buffer::from_cpu(Arc::<[u8]>::from(bytes));
    let length = buffer.byte_len();
    buffer.view(0, length).unwrap()
}

fn block_on<F: Future>(future: F) -> F::Output {
    let mut context = Context::from_waker(Waker::noop());
    let mut future = std::pin::pin!(future);
    loop {
        match future.as_mut().poll(&mut context) {
            Poll::Ready(value) => return value,
            Poll::Pending => std::thread::yield_now(),
        }
    }
}

#[test]
fn buffer_views_are_zero_copy_and_bounds_checked() {
    let buffer = Buffer::from_cpu(Arc::<[u8]>::from(vec![0, 1, 2, 3, 4, 5]));
    let view = buffer.view(2, 3).unwrap();
    assert_eq!(view.cpu_bytes(), Some(&[2, 3, 4][..]));
    assert_eq!(view.byte_len(), 3);
    assert!(buffer.view(5, 2).is_err());
}

#[test]
fn image_frame_validates_interleaved_layout() {
    let buffer = Buffer::from_cpu(Arc::<[u8]>::from(vec![0; 4 * 3 * 2]));
    let plane = ImagePlane {
        buffer: buffer.view(0, 24).unwrap(),
        width: 3,
        height: 2,
        row_stride: 12,
        pixel_stride: 4,
    };
    let image = ImageFrame::new(rgb_descriptor(3, 2), vec![plane]).unwrap();
    assert_eq!(image.descriptor().width, 3);
}

#[test]
fn image_frame_accepts_padding_without_trailing_padding_after_the_last_row() {
    let image = ImageFrame::new(
        rgb_descriptor(2, 2),
        vec![ImagePlane {
            buffer: cpu_view(vec![0; 24]),
            width: 2,
            height: 2,
            row_stride: 16,
            pixel_stride: 4,
        }],
    );
    assert!(image.is_ok());
}

#[test]
fn image_frame_validates_pixel_stride_without_requiring_unused_tail_padding() {
    let image = ImageFrame::new(
        rgb_descriptor(2, 2),
        vec![ImagePlane {
            buffer: cpu_view(vec![0; 28]),
            width: 2,
            height: 2,
            row_stride: 16,
            pixel_stride: 8,
        }],
    );
    assert!(image.is_ok());
}

#[test]
fn image_frame_validates_subsampled_nv12_planes() {
    let color = ColorEncoding {
        primaries: ColorPrimaries::Bt709,
        transfer: TransferFunction::Bt1886,
        matrix: MatrixCoefficients::Bt709,
        range: ColorRange::Limited,
    };
    let y = cpu_view(vec![0; 5 * 3]);
    let uv = cpu_view(vec![0; 6 * 2]);
    let image = ImageFrame::new(
        ImageDescriptor {
            width: 5,
            height: 3,
            pixel_format: PixelFormat::Nv12,
            color,
            alpha_mode: AlphaMode::None,
        },
        vec![
            ImagePlane {
                buffer: y,
                width: 5,
                height: 3,
                row_stride: 5,
                pixel_stride: 1,
            },
            ImagePlane {
                buffer: uv,
                width: 3,
                height: 2,
                row_stride: 6,
                pixel_stride: 2,
            },
        ],
    )
    .unwrap();
    assert_eq!(image.planes().len(), 2);
}

#[test]
fn image_frame_rejects_invalid_alpha_and_color_metadata() {
    let buffer = cpu_view(vec![0; 16]);
    let plane = ImagePlane {
        buffer,
        width: 2,
        height: 2,
        row_stride: 8,
        pixel_stride: 4,
    };
    let mut descriptor = rgb_descriptor(2, 2);
    descriptor.alpha_mode = AlphaMode::None;
    let error = ImageFrame::new(descriptor, vec![plane.clone()]).unwrap_err();
    assert_eq!(error.code, "invalid_alpha_mode");

    let mut descriptor = rgb_descriptor(2, 2);
    descriptor.color.matrix = MatrixCoefficients::Bt709;
    let error = ImageFrame::new(descriptor, vec![plane]).unwrap_err();
    assert_eq!(error.code, "invalid_color_matrix");
}

#[test]
fn video_frame_requires_a_single_exact_timebase() {
    let buffer = cpu_view(vec![0; 16]);
    let image = ImageFrame::new(
        rgb_descriptor(2, 2),
        vec![ImagePlane {
            buffer,
            width: 2,
            height: 2,
            row_stride: 8,
            pixel_stride: 4,
        }],
    )
    .unwrap();
    let timestamp = MediaTime {
        ticks: 10,
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
    };
    let duration = MediaTime {
        ticks: 1,
        timebase: timestamp.timebase.clone(),
    };
    assert!(VideoFrame::new(image.clone(), timestamp.clone(), duration).is_ok());
    let incompatible = MediaTime {
        ticks: 1,
        timebase: Rational {
            numerator: 24,
            denominator: 1,
        },
    };
    assert_eq!(
        VideoFrame::new(image, timestamp, incompatible)
            .unwrap_err()
            .code,
        "incompatible_video_timebases"
    );
}

#[test]
fn video_frame_accepts_equivalent_rational_timebases() {
    let image = ImageFrame::new(
        rgb_descriptor(1, 1),
        vec![ImagePlane {
            buffer: cpu_view(vec![0; 4]),
            width: 1,
            height: 1,
            row_stride: 4,
            pixel_stride: 4,
        }],
    )
    .unwrap();
    let timestamp = MediaTime {
        ticks: 10,
        timebase: Rational {
            numerator: 30,
            denominator: 1,
        },
    };
    let duration = MediaTime {
        ticks: 1,
        timebase: Rational {
            numerator: 60,
            denominator: 2,
        },
    };
    assert!(VideoFrame::new(image, timestamp, duration).is_ok());
}

#[test]
fn audio_block_validates_interleaved_and_planar_buffers() {
    let timestamp = MediaTime {
        ticks: 0,
        timebase: Rational {
            numerator: 48_000,
            denominator: 1,
        },
    };
    let interleaved = AudioBlock::new(
        AudioDescriptor {
            sample_rate: 48_000,
            channel_layout: AudioChannelLayout::Stereo,
            sample_format: AudioSampleFormat::F32,
            interleaved: true,
        },
        4,
        timestamp.clone(),
        vec![cpu_view(vec![0; 4 * 2 * 4])],
    );
    assert!(interleaved.is_ok());

    let planar = AudioBlock::new(
        AudioDescriptor {
            sample_rate: 48_000,
            channel_layout: AudioChannelLayout::Stereo,
            sample_format: AudioSampleFormat::F32,
            interleaved: false,
        },
        4,
        timestamp,
        vec![cpu_view(vec![0; 16]), cpu_view(vec![0; 16])],
    );
    assert!(planar.is_ok());
}

#[test]
fn geometry_buffer_checks_attribute_and_index_ranges() {
    let vertex_bytes = cpu_view(vec![0; 3 * 3 * 4]);
    let index_bytes = cpu_view(vec![0; 3 * 2]);
    let geometry = GeometryBuffer::new(
        PrimitiveTopology::Triangles,
        3,
        vec![GeometryAttribute {
            semantic: AttributeSemantic::Position,
            components: 3,
            format: ComponentFormat::F32,
            offset: 0,
            stride: 12,
            buffer: vertex_bytes,
        }],
        Some(IndexBuffer {
            format: IndexFormat::U16,
            count: 3,
            buffer: index_bytes,
        }),
    );
    assert!(geometry.is_ok());
}

#[derive(Debug)]
struct TestBackendResource {
    id: String,
    length: u64,
    ready: bool,
}

impl BackendResource for TestBackendResource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn backend_id(&self) -> &str {
        &self.id
    }

    fn byte_len(&self) -> u64 {
        self.length
    }

    fn is_ready(&self) -> bool {
        self.ready
    }

    fn wait_ready<'a>(&'a self, cancellation: CancellationToken) -> BackendResourceFuture<'a> {
        Box::pin(async move {
            if cancellation.is_cancelled() {
                return Err(BufferError {
                    code: "backend_resource_wait_cancelled",
                    message: "Backend resource completion wait was cancelled.".to_owned(),
                });
            }
            if self.ready {
                Ok(())
            } else {
                Err(BufferError {
                    code: "backend_resource_not_ready",
                    message: "The test backend resource is not ready.".to_owned(),
                })
            }
        })
    }
}

#[test]
fn backend_buffers_keep_opaque_resource_ownership() {
    let resource = Arc::new(TestBackendResource {
        id: "test.gpu".to_owned(),
        length: 4096,
        ready: false,
    });
    let buffer = Buffer::from_backend(resource);
    assert_eq!(buffer.backend_id(), Some("test.gpu"));
    assert_eq!(buffer.byte_len(), 4096);
    assert!(!buffer.is_ready());
    assert!(buffer.cpu_bytes().is_none());
    let resource = buffer.backend_resource().unwrap();
    assert_eq!(
        resource
            .as_any()
            .downcast_ref::<TestBackendResource>()
            .unwrap()
            .id,
        "test.gpu"
    );
    let view = buffer.view(0, 128).unwrap();
    assert!(view.backend_resource().is_some());
}

#[test]
fn backend_resource_completion_wait_observes_cancellation() {
    let buffer = Buffer::from_backend(Arc::new(TestBackendResource {
        id: "test.gpu".to_owned(),
        length: 16,
        ready: true,
    }));
    let view = buffer.view(0, 16).unwrap();
    block_on(view.wait_ready(CancellationToken::new())).unwrap();

    let cancellation = CancellationToken::new();
    cancellation.cancel();
    assert_eq!(
        block_on(view.wait_ready(cancellation)).unwrap_err().code,
        "backend_resource_wait_cancelled"
    );
}

#[test]
fn vector_scene_preserves_its_custom_port_version() {
    let scene = VectorScene {
        version: 3,
        commands: cpu_view(vec![1, 2, 3]),
    };
    assert_eq!(
        MediaValue::VectorScene(scene).data_type(),
        PortType::Custom {
            id: "vector.scene".to_owned(),
            version: 3
        }
    );
}

#[test]
fn media_values_map_to_their_declared_port_types() {
    let payload = CustomPayload {
        type_id: "vendor.payload".to_owned(),
        version: 2,
        buffer: cpu_view(vec![1, 2, 3]),
    };
    assert_eq!(
        MediaValue::Custom(payload).data_type(),
        PortType::Custom {
            id: "vendor.payload".to_owned(),
            version: 2
        }
    );
}
