use std::collections::BTreeMap;

use aevum_core::{ExecutionSemantics, Rational, TemporalWindow};
use serde_json::{Map, Number, Value};
use sha2::{Digest, Sha256};

use crate::{
    AudioChannelLayout, AudioSampleFormat, ColorEncoding, ColorPrimaries, ColorRange,
    ComponentFormat, EvaluationRequest, GeometryBuffer, ImageFrame, IndexFormat, KernelDescriptor,
    KernelDeterminism, MatrixCoefficients, MediaTime, MediaValue, PixelFormat, PrimitiveTopology,
    TransferFunction,
};

pub const EVALUATION_CACHE_IDENTITY_VERSION: u32 = 1;

/// Cacheability is deliberately independent from a kernel's determinism declaration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum KernelCachePolicy {
    /// The default for every kernel. Results are never reused.
    #[default]
    Never,
    /// The implementation promises purity, no external dependencies, and no observable effects.
    Pure,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CacheIneligibleReason {
    PolicyDisabled,
    MissingInputProvenance,
    NondeterministicKernel,
    StatefulKernel,
    StreamRequestHasNoCursorIdentity,
    OpaqueBackendResource,
    UnsupportedValue,
}

/// Identifies one upstream connection and the exact request used to produce its value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheInputProvenance {
    pub source_node_id: String,
    pub source_port_id: String,
    pub upstream_request: EvaluationRequest,
}

/// All data that can affect the observable output of one kernel invocation.
pub struct EvaluationCacheIdentityInput<'a> {
    pub node_id: &'a str,
    pub descriptor: &'a KernelDescriptor,
    pub cache_policy: KernelCachePolicy,
    pub execution: &'a ExecutionSemantics,
    pub parameters: &'a Map<String, Value>,
    pub request: &'a EvaluationRequest,
    pub temporal_window: TemporalWindow,
    pub project_timebase: &'a Rational,
    /// Port order is canonical; value order within a port is semantically significant.
    pub inputs: &'a BTreeMap<String, Vec<MediaValue>>,
    /// Includes connection provenance independently from the assembled payload bytes.
    pub provenance: &'a BTreeMap<String, Vec<CacheInputProvenance>>,
}

/// A versioned, deterministic byte identity. It intentionally exposes bytes rather than relying
/// on a process-randomized or implementation-unspecified standard-library hash.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EvaluationCacheKey([u8; 32]);

impl EvaluationCacheKey {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn try_build(
        input: EvaluationCacheIdentityInput<'_>,
    ) -> Result<Self, CacheIneligibleReason> {
        if input.cache_policy != KernelCachePolicy::Pure {
            return Err(CacheIneligibleReason::PolicyDisabled);
        }
        match input.descriptor.determinism {
            KernelDeterminism::Nondeterministic => {
                return Err(CacheIneligibleReason::NondeterministicKernel);
            }
            KernelDeterminism::Deterministic | KernelDeterminism::BackendDeterministic => {}
        }
        if matches!(input.execution, ExecutionSemantics::Stateful { .. }) {
            return Err(CacheIneligibleReason::StatefulKernel);
        }
        input
            .request
            .validate()
            .map_err(|_| CacheIneligibleReason::UnsupportedValue)?;
        if !input.project_timebase.is_positive() {
            return Err(CacheIneligibleReason::UnsupportedValue);
        }
        if input.inputs.len() != input.provenance.len()
            || input.inputs.iter().any(|(port, values)| {
                input
                    .provenance
                    .get(port)
                    .is_none_or(|sources| sources.len() != values.len())
            })
        {
            return Err(CacheIneligibleReason::MissingInputProvenance);
        }
        if input.request.kind() == crate::EvaluationRequestKind::Stream {
            return Err(CacheIneligibleReason::StreamRequestHasNoCursorIdentity);
        }

        let mut encoder = Encoder::default();
        encoder.u32(EVALUATION_CACHE_IDENTITY_VERSION);
        encoder.string(input.node_id);
        encoder.string(&input.descriptor.key.node_kind);
        encoder.u32(input.descriptor.key.node_definition_version);
        encoder.string(&input.descriptor.implementation_id);
        encoder.u32(input.descriptor.implementation_version);
        encoder.string(&input.descriptor.backend_id);
        encoder.u8(match input.descriptor.determinism {
            KernelDeterminism::Deterministic => 0,
            KernelDeterminism::BackendDeterministic => 1,
            KernelDeterminism::Nondeterministic => 2,
        });

        let mut capabilities = input.descriptor.capabilities.iter().collect::<Vec<_>>();
        capabilities.sort_by(|left, right| {
            (&left.id, left.version, left.optional).cmp(&(&right.id, right.version, right.optional))
        });
        encoder.usize(capabilities.len());
        for capability in capabilities {
            encoder.string(&capability.id);
            encoder.u32(capability.version);
            encoder.bool(capability.optional);
        }

        match input.execution {
            ExecutionSemantics::Stateless => encoder.u8(0),
            ExecutionSemantics::Stateful { .. } => {
                return Err(CacheIneligibleReason::StatefulKernel);
            }
            ExecutionSemantics::Temporal {
                lookback_ticks,
                lookahead_ticks,
            } => {
                encoder.u8(1);
                encoder.u64(*lookback_ticks);
                encoder.u64(*lookahead_ticks);
            }
        }
        encode_json_map(&mut encoder, input.parameters);
        encode_request(&mut encoder, input.request)?;
        encoder.u64(input.temporal_window.lookback_ticks);
        encoder.u64(input.temporal_window.lookahead_ticks);
        encode_rational(&mut encoder, input.project_timebase);

        encoder.usize(input.inputs.len());
        for (port_id, values) in input.inputs {
            encoder.string(port_id);
            encoder.usize(values.len());
            for value in values {
                encode_media_value(&mut encoder, value)?;
            }
        }

        encoder.usize(input.provenance.len());
        for (target_port, sources) in input.provenance {
            encoder.string(target_port);
            encoder.usize(sources.len());
            for source in sources {
                encoder.string(&source.source_node_id);
                encoder.string(&source.source_port_id);
                encode_request(&mut encoder, &source.upstream_request)?;
            }
        }

        Ok(Self(encoder.finish()))
    }
}

#[derive(Default)]
struct Encoder {
    hasher: Sha256,
}

impl Encoder {
    fn raw(&mut self, bytes: &[u8]) {
        self.hasher.update(bytes);
    }
    fn u8(&mut self, value: u8) {
        self.hasher.update([value]);
    }
    fn bool(&mut self, value: bool) {
        self.u8(u8::from(value));
    }
    fn u32(&mut self, value: u32) {
        self.raw(&value.to_be_bytes());
    }
    fn u64(&mut self, value: u64) {
        self.raw(&value.to_be_bytes());
    }
    fn u128(&mut self, value: u128) {
        self.raw(&value.to_be_bytes());
    }
    fn i128(&mut self, value: i128) {
        self.raw(&value.to_be_bytes());
    }
    fn usize(&mut self, value: usize) {
        self.u64(u64::try_from(value).expect("collection length fits u64"));
    }
    fn bytes(&mut self, value: &[u8]) {
        self.usize(value.len());
        self.raw(value);
    }
    fn string(&mut self, value: &str) {
        self.bytes(value.as_bytes());
    }
    fn finish(self) -> [u8; 32] {
        self.hasher.finalize().into()
    }
}

fn encode_json_map(encoder: &mut Encoder, map: &Map<String, Value>) {
    encoder.usize(map.len());
    // serde_json's default map is ordered, but explicitly sorting keeps this contract independent
    // of the map implementation selected by downstream feature unification.
    let mut entries = map.iter().collect::<Vec<_>>();
    entries.sort_by(|left, right| left.0.cmp(right.0));
    for (key, value) in entries {
        encoder.string(key);
        encode_json_value(encoder, value);
    }
}

fn encode_json_value(encoder: &mut Encoder, value: &Value) {
    match value {
        Value::Null => encoder.u8(0),
        Value::Bool(value) => {
            encoder.u8(1);
            encoder.bool(*value);
        }
        Value::Number(value) => {
            encoder.u8(2);
            encode_number(encoder, value);
        }
        Value::String(value) => {
            encoder.u8(3);
            encoder.string(value);
        }
        Value::Array(values) => {
            encoder.u8(4);
            encoder.usize(values.len());
            for value in values {
                encode_json_value(encoder, value);
            }
        }
        Value::Object(values) => {
            encoder.u8(5);
            encode_json_map(encoder, values);
        }
    }
}

fn encode_number(encoder: &mut Encoder, value: &Number) {
    // Keep the exact JSON number token. This may conservatively distinguish equivalent spellings,
    // but cannot merge distinct decimal values through an f64 conversion.
    encoder.string(&value.to_string());
}

fn encode_rational(encoder: &mut Encoder, value: &Rational) {
    let numerator = i128::from(value.numerator);
    let denominator = u128::from(value.denominator);
    let divisor = gcd(numerator.unsigned_abs(), denominator);
    encoder.i128(numerator / i128::try_from(divisor).expect("positive rational divisor"));
    encoder.u128(denominator / divisor);
}

fn encode_time(encoder: &mut Encoder, value: &MediaTime) -> Result<(), CacheIneligibleReason> {
    if !value.is_valid() {
        return Err(CacheIneligibleReason::UnsupportedValue);
    }
    let numerator = i128::from(value.ticks)
        .checked_mul(i128::from(value.timebase.denominator))
        .ok_or(CacheIneligibleReason::UnsupportedValue)?;
    let denominator = u128::try_from(value.timebase.numerator)
        .map_err(|_| CacheIneligibleReason::UnsupportedValue)?;
    let divisor = gcd(numerator.unsigned_abs(), denominator);
    encoder.i128(
        numerator / i128::try_from(divisor).map_err(|_| CacheIneligibleReason::UnsupportedValue)?,
    );
    encoder.u128(denominator / divisor);
    Ok(())
}

fn gcd(mut left: u128, mut right: u128) -> u128 {
    while right != 0 {
        let remainder = left % right;
        left = right;
        right = remainder;
    }
    left.max(1)
}

fn encode_request(
    encoder: &mut Encoder,
    request: &EvaluationRequest,
) -> Result<(), CacheIneligibleReason> {
    match request {
        EvaluationRequest::At { time } => {
            encoder.u8(0);
            encode_time(encoder, time)?;
        }
        EvaluationRequest::Interval {
            interval,
            max_items,
        } => {
            encoder.u8(1);
            encode_time(encoder, &interval.start)?;
            encode_time(encoder, &interval.end)?;
            encoder.usize(max_items.get());
        }
        EvaluationRequest::Frame {
            timestamp,
            duration,
        } => {
            encoder.u8(2);
            encode_time(encoder, timestamp)?;
            encode_time(encoder, duration)?;
        }
        EvaluationRequest::AudioSamples {
            timestamp,
            sample_rate,
            frames,
        } => {
            encoder.u8(3);
            encode_time(encoder, timestamp)?;
            encoder.u32(*sample_rate);
            encoder.u64(*frames);
        }
        EvaluationRequest::Stream { .. } => {
            return Err(CacheIneligibleReason::StreamRequestHasNoCursorIdentity);
        }
    }
    Ok(())
}

fn encode_buffer_view(
    encoder: &mut Encoder,
    view: &crate::BufferView,
) -> Result<(), CacheIneligibleReason> {
    let bytes = view
        .cpu_bytes()
        .ok_or(CacheIneligibleReason::OpaqueBackendResource)?;
    encoder.u64(view.offset());
    encoder.u64(view.byte_len());
    encoder.u64(view.backing_byte_len());
    encoder.bytes(bytes);
    Ok(())
}

fn encode_media_value(
    encoder: &mut Encoder,
    value: &MediaValue,
) -> Result<(), CacheIneligibleReason> {
    match value {
        MediaValue::Image(image) => {
            encoder.u8(0);
            encode_image(encoder, image)?;
        }
        MediaValue::VideoFrame(frame) => {
            encoder.u8(1);
            encode_image(encoder, &frame.image)?;
            encode_time(encoder, &frame.timestamp)?;
            encode_time(encoder, &frame.duration)?;
        }
        MediaValue::AudioBlock(audio) => {
            encoder.u8(2);
            let descriptor = audio.descriptor();
            encoder.u32(descriptor.sample_rate);
            match descriptor.channel_layout {
                AudioChannelLayout::Mono => encoder.u8(0),
                AudioChannelLayout::Stereo => encoder.u8(1),
                AudioChannelLayout::Surround51 => encoder.u8(2),
                AudioChannelLayout::Surround71 => encoder.u8(3),
                AudioChannelLayout::Discrete(channels) => {
                    encoder.u8(4);
                    encoder.u32(u32::from(channels));
                }
            }
            encoder.u8(match descriptor.sample_format {
                AudioSampleFormat::F32 => 0,
                AudioSampleFormat::F64 => 1,
                AudioSampleFormat::I16 => 2,
                AudioSampleFormat::I24 => 3,
                AudioSampleFormat::I32 => 4,
            });
            encoder.bool(descriptor.interleaved);
            encoder.u64(audio.frames());
            encode_time(encoder, audio.timestamp())?;
            encoder.usize(audio.planes().len());
            for plane in audio.planes() {
                encode_buffer_view(encoder, plane)?;
            }
        }
        MediaValue::Geometry(geometry) => {
            encoder.u8(3);
            encode_geometry(encoder, geometry)?;
        }
        MediaValue::Mask(image) => {
            encoder.u8(4);
            encode_image(encoder, image)?;
        }
        MediaValue::VectorScene(scene) => {
            encoder.u8(5);
            encoder.u32(scene.version);
            encode_buffer_view(encoder, &scene.commands)?;
        }
        MediaValue::Text(value) => {
            encoder.u8(6);
            encoder.string(value);
        }
        MediaValue::Event(buffer) => {
            encoder.u8(7);
            encode_buffer_view(encoder, buffer)?;
        }
        MediaValue::Custom(payload) => {
            encoder.u8(8);
            encoder.string(&payload.type_id);
            encoder.u32(payload.version);
            encode_buffer_view(encoder, &payload.buffer)?;
        }
    }
    Ok(())
}

fn encode_image(encoder: &mut Encoder, image: &ImageFrame) -> Result<(), CacheIneligibleReason> {
    let descriptor = image.descriptor();
    encoder.u32(descriptor.width);
    encoder.u32(descriptor.height);
    encoder.u8(match descriptor.pixel_format {
        PixelFormat::R8 => 0,
        PixelFormat::Rg8 => 1,
        PixelFormat::Rgb8 => 2,
        PixelFormat::Rgba8 => 3,
        PixelFormat::Rgba16Float => 4,
        PixelFormat::Rgba32Float => 5,
        PixelFormat::Nv12 => 6,
        PixelFormat::P010 => 7,
        PixelFormat::Yuv420p8 => 8,
    });
    encode_color(encoder, &descriptor.color);
    encoder.u8(match descriptor.alpha_mode {
        crate::AlphaMode::None => 0,
        crate::AlphaMode::Straight => 1,
        crate::AlphaMode::Premultiplied => 2,
    });
    encoder.usize(image.planes().len());
    for plane in image.planes() {
        encoder.u32(plane.width);
        encoder.u32(plane.height);
        encoder.u64(plane.row_stride);
        encoder.u32(plane.pixel_stride);
        encode_buffer_view(encoder, &plane.buffer)?;
    }
    Ok(())
}

fn encode_color(encoder: &mut Encoder, color: &ColorEncoding) {
    match color.primaries {
        ColorPrimaries::Bt709 => encoder.u8(0),
        ColorPrimaries::Bt2020 => encoder.u8(1),
        ColorPrimaries::DisplayP3 => encoder.u8(2),
        ColorPrimaries::AcesCg => encoder.u8(3),
        ColorPrimaries::Custom(value) => {
            encoder.u8(4);
            encoder.u32(value);
        }
    }
    match color.transfer {
        TransferFunction::Linear => encoder.u8(0),
        TransferFunction::Srgb => encoder.u8(1),
        TransferFunction::Bt1886 => encoder.u8(2),
        TransferFunction::Pq => encoder.u8(3),
        TransferFunction::Hlg => encoder.u8(4),
        TransferFunction::Custom(value) => {
            encoder.u8(5);
            encoder.u32(value);
        }
    }
    match color.matrix {
        MatrixCoefficients::Identity => encoder.u8(0),
        MatrixCoefficients::Bt601 => encoder.u8(1),
        MatrixCoefficients::Bt709 => encoder.u8(2),
        MatrixCoefficients::Bt2020Ncl => encoder.u8(3),
        MatrixCoefficients::Custom(value) => {
            encoder.u8(4);
            encoder.u32(value);
        }
    }
    encoder.u8(match color.range {
        ColorRange::Full => 0,
        ColorRange::Limited => 1,
    });
}

fn encode_geometry(
    encoder: &mut Encoder,
    geometry: &GeometryBuffer,
) -> Result<(), CacheIneligibleReason> {
    encoder.u8(match geometry.topology() {
        PrimitiveTopology::Points => 0,
        PrimitiveTopology::Lines => 1,
        PrimitiveTopology::LineStrip => 2,
        PrimitiveTopology::Triangles => 3,
        PrimitiveTopology::TriangleStrip => 4,
    });
    encoder.u64(geometry.vertex_count());
    encoder.usize(geometry.attributes().len());
    for attribute in geometry.attributes() {
        match &attribute.semantic {
            crate::AttributeSemantic::Position => encoder.u8(0),
            crate::AttributeSemantic::Normal => encoder.u8(1),
            crate::AttributeSemantic::Tangent => encoder.u8(2),
            crate::AttributeSemantic::TexCoord(index) => {
                encoder.u8(3);
                encoder.u8(*index);
            }
            crate::AttributeSemantic::Color(index) => {
                encoder.u8(4);
                encoder.u8(*index);
            }
            crate::AttributeSemantic::Custom(name) => {
                encoder.u8(5);
                encoder.string(name);
            }
        }
        encoder.u8(attribute.components);
        encoder.u8(match attribute.format {
            ComponentFormat::F16 => 0,
            ComponentFormat::F32 => 1,
            ComponentFormat::F64 => 2,
            ComponentFormat::I8 => 3,
            ComponentFormat::U8 => 4,
            ComponentFormat::I16 => 5,
            ComponentFormat::U16 => 6,
            ComponentFormat::I32 => 7,
            ComponentFormat::U32 => 8,
        });
        encoder.u64(attribute.offset);
        encoder.u64(attribute.stride);
        encode_buffer_view(encoder, &attribute.buffer)?;
    }
    match geometry.indices() {
        None => encoder.u8(0),
        Some(indices) => {
            encoder.u8(1);
            encoder.u8(match indices.format {
                IndexFormat::U16 => 0,
                IndexFormat::U32 => 1,
            });
            encoder.u64(indices.count);
            encode_buffer_view(encoder, &indices.buffer)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_descriptor(determinism: KernelDeterminism) -> KernelDescriptor {
        KernelDescriptor {
            key: crate::KernelKey {
                node_kind: "aevum.test.identity".to_owned(),
                node_definition_version: 1,
            },
            implementation_id: "aevum.test.identity.cpu".to_owned(),
            implementation_version: 1,
            backend_id: "cpu".to_owned(),
            capabilities: Vec::new(),
            request_kinds: std::collections::BTreeSet::from([crate::EvaluationRequestKind::At]),
            determinism,
        }
    }

    fn build_test_key<'a>(
        descriptor: &'a KernelDescriptor,
        execution: &'a ExecutionSemantics,
        parameters: &'a Map<String, Value>,
        request: &'a EvaluationRequest,
        inputs: &'a BTreeMap<String, Vec<MediaValue>>,
        provenance: &'a BTreeMap<String, Vec<CacheInputProvenance>>,
        node_id: &'a str,
    ) -> Result<EvaluationCacheKey, CacheIneligibleReason> {
        EvaluationCacheKey::try_build(EvaluationCacheIdentityInput {
            node_id,
            descriptor,
            cache_policy: KernelCachePolicy::Pure,
            execution,
            parameters,
            request,
            temporal_window: TemporalWindow::default(),
            project_timebase: &Rational {
                numerator: 30,
                denominator: 1,
            },
            inputs,
            provenance,
        })
    }

    #[test]
    fn cache_key_changes_with_node_identity() {
        let descriptor = test_descriptor(KernelDeterminism::Deterministic);
        let execution = ExecutionSemantics::Stateless;
        let parameters = Map::new();
        let request = EvaluationRequest::At {
            time: MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        };
        let inputs = BTreeMap::new();
        let provenance = BTreeMap::new();
        let first = build_test_key(
            &descriptor,
            &execution,
            &parameters,
            &request,
            &inputs,
            &provenance,
            "node-a",
        )
        .unwrap();
        let second = build_test_key(
            &descriptor,
            &execution,
            &parameters,
            &request,
            &inputs,
            &provenance,
            "node-b",
        )
        .unwrap();
        assert_ne!(first, second);
    }

    #[test]
    fn stateful_and_nondeterministic_kernels_are_never_cacheable() {
        let parameters = Map::new();
        let request = EvaluationRequest::At {
            time: MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        };
        let inputs = BTreeMap::new();
        let provenance = BTreeMap::new();
        let stateful = ExecutionSemantics::Stateful {
            scope: aevum_core::StateScope::PerNode,
        };
        let deterministic = test_descriptor(KernelDeterminism::Deterministic);
        assert_eq!(
            build_test_key(
                &deterministic,
                &stateful,
                &parameters,
                &request,
                &inputs,
                &provenance,
                "node",
            )
            .unwrap_err(),
            CacheIneligibleReason::StatefulKernel
        );

        let stateless = ExecutionSemantics::Stateless;
        let nondeterministic = test_descriptor(KernelDeterminism::Nondeterministic);
        assert_eq!(
            build_test_key(
                &nondeterministic,
                &stateless,
                &parameters,
                &request,
                &inputs,
                &provenance,
                "node",
            )
            .unwrap_err(),
            CacheIneligibleReason::NondeterministicKernel
        );
    }

    #[test]
    fn stream_requests_fail_closed_without_cursor_identity() {
        let descriptor = test_descriptor(KernelDeterminism::Deterministic);
        let execution = ExecutionSemantics::Stateless;
        let parameters = Map::new();
        let request = EvaluationRequest::Stream {
            start: None,
            end: None,
            max_items: std::num::NonZeroUsize::new(1).unwrap(),
        };
        let inputs = BTreeMap::new();
        let provenance = BTreeMap::new();
        assert_eq!(
            build_test_key(
                &descriptor,
                &execution,
                &parameters,
                &request,
                &inputs,
                &provenance,
                "node",
            )
            .unwrap_err(),
            CacheIneligibleReason::StreamRequestHasNoCursorIdentity
        );
    }

    #[test]
    fn interval_identity_includes_the_item_limit() {
        let interval = crate::TimeInterval::new(
            MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
            MediaTime {
                ticks: 30,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        )
        .unwrap();
        let mut one = Encoder::default();
        let mut two = Encoder::default();
        encode_request(
            &mut one,
            &EvaluationRequest::Interval {
                interval: interval.clone(),
                max_items: std::num::NonZeroUsize::new(1).unwrap(),
            },
        )
        .unwrap();
        encode_request(
            &mut two,
            &EvaluationRequest::Interval {
                interval,
                max_items: std::num::NonZeroUsize::new(2).unwrap(),
            },
        )
        .unwrap();
        assert_ne!(one.finish(), two.finish());
    }

    #[test]
    fn equivalent_project_timebases_have_the_same_encoding() {
        let mut left = Encoder::default();
        let mut right = Encoder::default();
        encode_rational(
            &mut left,
            &Rational {
                numerator: 30,
                denominator: 1,
            },
        );
        encode_rational(
            &mut right,
            &Rational {
                numerator: 60,
                denominator: 2,
            },
        );
        assert_eq!(left.finish(), right.finish());
    }

    #[test]
    fn input_values_without_matching_connection_provenance_are_rejected() {
        let descriptor = test_descriptor(KernelDeterminism::Deterministic);
        let execution = ExecutionSemantics::Stateless;
        let parameters = Map::new();
        let request = EvaluationRequest::At {
            time: MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        };
        let inputs = BTreeMap::from([(
            "source".to_owned(),
            vec![MediaValue::Text("value".to_owned())],
        )]);
        let provenance = BTreeMap::new();
        assert_eq!(
            build_test_key(
                &descriptor,
                &execution,
                &parameters,
                &request,
                &inputs,
                &provenance,
                "node",
            )
            .unwrap_err(),
            CacheIneligibleReason::MissingInputProvenance
        );
    }

    #[test]
    fn cache_policy_is_disabled_by_default() {
        assert_eq!(KernelCachePolicy::default(), KernelCachePolicy::Never);
    }

    #[test]
    fn exact_media_times_with_equivalent_timebases_have_the_same_encoding() {
        let mut left = Encoder::default();
        let mut right = Encoder::default();
        encode_time(
            &mut left,
            &MediaTime {
                ticks: 30,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        )
        .unwrap();
        encode_time(
            &mut right,
            &MediaTime {
                ticks: 30,
                timebase: Rational {
                    numerator: 60,
                    denominator: 2,
                },
            },
        )
        .unwrap();
        assert_eq!(left.finish(), right.finish());
    }

    #[test]
    fn exact_media_times_do_not_pass_through_floating_point() {
        let mut left = Encoder::default();
        let mut right = Encoder::default();
        encode_time(
            &mut left,
            &MediaTime {
                ticks: 9_007_199_254_740_993,
                timebase: Rational {
                    numerator: 1,
                    denominator: 1,
                },
            },
        )
        .unwrap();
        encode_time(
            &mut right,
            &MediaTime {
                ticks: 9_007_199_254_740_992,
                timebase: Rational {
                    numerator: 1,
                    denominator: 1,
                },
            },
        )
        .unwrap();
        assert_ne!(left.finish(), right.finish());
    }

    #[test]
    fn json_object_key_order_is_canonical() {
        let left: Map<String, Value> =
            serde_json::from_str(r#"{"z":1,"a":{"y":2,"b":3}}"#).unwrap();
        let right: Map<String, Value> =
            serde_json::from_str(r#"{"a":{"b":3,"y":2},"z":1}"#).unwrap();
        let mut left_bytes = Encoder::default();
        let mut right_bytes = Encoder::default();
        encode_json_map(&mut left_bytes, &left);
        encode_json_map(&mut right_bytes, &right);
        assert_eq!(left_bytes.finish(), right_bytes.finish());
    }

    #[test]
    fn json_numbers_keep_their_exact_serialized_token() {
        let integer: Number = serde_json::from_str("9007199254740993").unwrap();
        let rounded: Number = serde_json::from_str("9007199254740992").unwrap();
        let mut left = Encoder::default();
        let mut right = Encoder::default();
        encode_number(&mut left, &integer);
        encode_number(&mut right, &rounded);
        assert_ne!(left.finish(), right.finish());
    }
}
