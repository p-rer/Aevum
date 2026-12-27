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

/// A versioned, deterministic SHA-256 digest of the canonical identity stream. It exposes the
/// complete digest rather than relying on a process-randomized standard-library hash.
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
    use std::{collections::HashSet, sync::Arc};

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

    struct TestKeyOptions<'a> {
        descriptor: &'a KernelDescriptor,
        execution: &'a ExecutionSemantics,
        parameters: &'a Map<String, Value>,
        request: &'a EvaluationRequest,
        inputs: &'a BTreeMap<String, Vec<MediaValue>>,
        provenance: &'a BTreeMap<String, Vec<CacheInputProvenance>>,
        node_id: &'a str,
        cache_policy: KernelCachePolicy,
        temporal_window: TemporalWindow,
        project_timebase: &'a Rational,
    }

    fn build_test_key_with_options(
        options: TestKeyOptions<'_>,
    ) -> Result<EvaluationCacheKey, CacheIneligibleReason> {
        EvaluationCacheKey::try_build(EvaluationCacheIdentityInput {
            node_id: options.node_id,
            descriptor: options.descriptor,
            cache_policy: options.cache_policy,
            execution: options.execution,
            parameters: options.parameters,
            request: options.request,
            temporal_window: options.temporal_window,
            project_timebase: options.project_timebase,
            inputs: options.inputs,
            provenance: options.provenance,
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

    fn cpu_view(bytes: &[u8]) -> crate::BufferView {
        let buffer = crate::Buffer::from_cpu(Arc::<[u8]>::from(bytes.to_vec()));
        buffer.view(0, bytes.len() as u64).unwrap()
    }

    fn test_image(transfer: TransferFunction) -> ImageFrame {
        ImageFrame::new(
            crate::ImageDescriptor {
                width: 1,
                height: 1,
                pixel_format: PixelFormat::Rgba8,
                color: ColorEncoding {
                    primaries: ColorPrimaries::Bt709,
                    transfer,
                    matrix: MatrixCoefficients::Identity,
                    range: ColorRange::Full,
                },
                alpha_mode: crate::AlphaMode::Straight,
            },
            vec![crate::ImagePlane {
                buffer: cpu_view(&[1, 2, 3, 4]),
                width: 1,
                height: 1,
                row_stride: 4,
                pixel_stride: 4,
            }],
        )
        .unwrap()
    }

    fn test_media_values() -> Vec<MediaValue> {
        let image = test_image(TransferFunction::Srgb);
        let timestamp = MediaTime {
            ticks: 0,
            timebase: Rational {
                numerator: 30,
                denominator: 1,
            },
        };
        let duration = MediaTime {
            ticks: 1,
            timebase: Rational {
                numerator: 30,
                denominator: 1,
            },
        };
        let video = crate::VideoFrame::new(image.clone(), timestamp.clone(), duration).unwrap();
        let audio = crate::AudioBlock::new(
            crate::AudioDescriptor {
                sample_rate: 48_000,
                channel_layout: AudioChannelLayout::Stereo,
                sample_format: AudioSampleFormat::F32,
                interleaved: true,
            },
            1,
            MediaTime {
                ticks: 0,
                timebase: Rational {
                    numerator: 48_000,
                    denominator: 1,
                },
            },
            vec![cpu_view(&[0; 8])],
        )
        .unwrap();
        let geometry = GeometryBuffer::new(
            PrimitiveTopology::Points,
            1,
            vec![crate::GeometryAttribute {
                semantic: crate::AttributeSemantic::Position,
                components: 3,
                format: ComponentFormat::F32,
                offset: 0,
                stride: 12,
                buffer: cpu_view(&[0; 12]),
            }],
            None,
        )
        .unwrap();

        vec![
            MediaValue::Image(image.clone()),
            MediaValue::VideoFrame(video),
            MediaValue::AudioBlock(audio),
            MediaValue::Geometry(geometry),
            MediaValue::Mask(image),
            MediaValue::VectorScene(crate::VectorScene {
                version: 1,
                commands: cpu_view(&[1, 2, 3]),
            }),
            MediaValue::Text("cache identity".to_owned()),
            MediaValue::Event(cpu_view(&[4, 5, 6])),
            MediaValue::Custom(crate::CustomPayload {
                type_id: "test.payload".to_owned(),
                version: 2,
                buffer: cpu_view(&[7, 8, 9]),
            }),
        ]
    }

    #[test]
    fn every_media_value_variant_has_a_stable_distinct_fingerprint() {
        let values = test_media_values();
        assert_eq!(values.len(), 9);
        let mut fingerprints = HashSet::new();

        for value in &values {
            let mut first = Encoder::default();
            let mut second = Encoder::default();
            encode_media_value(&mut first, value).unwrap();
            encode_media_value(&mut second, value).unwrap();
            let first = first.finish();
            assert_eq!(first, second.finish());
            assert!(
                fingerprints.insert(first),
                "media variants must have distinct tags"
            );
        }
    }

    #[test]
    fn image_descriptor_changes_the_media_fingerprint() {
        let srgb = MediaValue::Image(test_image(TransferFunction::Srgb));
        let linear = MediaValue::Image(test_image(TransferFunction::Linear));
        let mut srgb_hash = Encoder::default();
        let mut linear_hash = Encoder::default();
        encode_media_value(&mut srgb_hash, &srgb).unwrap();
        encode_media_value(&mut linear_hash, &linear).unwrap();
        assert_ne!(srgb_hash.finish(), linear_hash.finish());
    }

    #[test]
    fn buffer_view_offset_and_contents_change_the_fingerprint() {
        let first_buffer = crate::Buffer::from_cpu(Arc::<[u8]>::from(vec![1, 2, 3, 4]));
        let second_buffer = crate::Buffer::from_cpu(Arc::<[u8]>::from(vec![1, 3, 3, 4]));
        let first_view = first_buffer.view(0, 2).unwrap();
        let shifted_view = first_buffer.view(1, 2).unwrap();
        let changed_view = second_buffer.view(0, 2).unwrap();

        let mut first = Encoder::default();
        let mut shifted = Encoder::default();
        let mut changed = Encoder::default();
        encode_buffer_view(&mut first, &first_view).unwrap();
        encode_buffer_view(&mut shifted, &shifted_view).unwrap();
        encode_buffer_view(&mut changed, &changed_view).unwrap();

        assert_ne!(first.finish(), shifted.finish());
        let mut first = Encoder::default();
        let mut changed = Encoder::default();
        encode_buffer_view(&mut first, &first_view).unwrap();
        encode_buffer_view(&mut changed, &changed_view).unwrap();
        assert_ne!(first.finish(), changed.finish());
    }

    #[derive(Debug)]
    struct OpaqueTestResource;

    impl crate::BackendResource for OpaqueTestResource {
        fn backend_id(&self) -> &str {
            "test.gpu"
        }

        fn byte_len(&self) -> u64 {
            4
        }

        fn is_ready(&self) -> bool {
            true
        }

        fn wait_ready<'a>(
            &'a self,
            _cancellation: crate::CancellationToken,
        ) -> crate::BackendResourceFuture<'a> {
            Box::pin(std::future::ready(Ok(())))
        }

        fn as_any(&self) -> &dyn std::any::Any {
            self
        }
    }

    #[test]
    fn opaque_backend_resources_are_rejected() {
        let buffer = crate::Buffer::from_backend(Arc::new(OpaqueTestResource));
        let view = buffer.view(0, 4).unwrap();
        let mut encoder = Encoder::default();
        assert_eq!(
            encode_buffer_view(&mut encoder, &view).unwrap_err(),
            CacheIneligibleReason::OpaqueBackendResource
        );
    }

    #[test]
    fn connection_provenance_changes_the_cache_key() {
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
            "input".to_owned(),
            vec![MediaValue::Text("same payload".to_owned())],
        )]);
        let first_provenance = BTreeMap::from([(
            "input".to_owned(),
            vec![CacheInputProvenance {
                source_node_id: "source-a".to_owned(),
                source_port_id: "out".to_owned(),
                upstream_request: request.clone(),
            }],
        )]);
        let second_provenance = BTreeMap::from([(
            "input".to_owned(),
            vec![CacheInputProvenance {
                source_node_id: "source-b".to_owned(),
                source_port_id: "out".to_owned(),
                upstream_request: request.clone(),
            }],
        )]);
        let first = build_test_key(
            &descriptor,
            &execution,
            &parameters,
            &request,
            &inputs,
            &first_provenance,
            "node",
        )
        .unwrap();
        let second = build_test_key(
            &descriptor,
            &execution,
            &parameters,
            &request,
            &inputs,
            &second_provenance,
            "node",
        )
        .unwrap();
        assert_ne!(first, second);
    }

    #[test]
    fn backend_and_kernel_implementation_versions_change_the_cache_key() {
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
        let descriptor = test_descriptor(KernelDeterminism::Deterministic);
        let baseline = build_test_key(
            &descriptor,
            &execution,
            &parameters,
            &request,
            &inputs,
            &provenance,
            "node",
        )
        .unwrap();

        let mut backend_changed = test_descriptor(KernelDeterminism::Deterministic);
        backend_changed.backend_id = "cpu.variant".to_owned();
        let backend_key = build_test_key(
            &backend_changed,
            &execution,
            &parameters,
            &request,
            &inputs,
            &provenance,
            "node",
        )
        .unwrap();

        let mut implementation_changed = test_descriptor(KernelDeterminism::Deterministic);
        implementation_changed.implementation_version += 1;
        let implementation_key = build_test_key(
            &implementation_changed,
            &execution,
            &parameters,
            &request,
            &inputs,
            &provenance,
            "node",
        )
        .unwrap();

        assert_ne!(baseline, backend_key);
        assert_ne!(baseline, implementation_key);
    }

    #[test]
    fn parameter_changes_produce_different_cache_keys() {
        let descriptor = test_descriptor(KernelDeterminism::Deterministic);
        let execution = ExecutionSemantics::Stateless;
        let first_parameters: Map<String, Value> = serde_json::from_str(r#"{"gain":1}"#).unwrap();
        let second_parameters: Map<String, Value> = serde_json::from_str(r#"{"gain":2}"#).unwrap();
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
            &first_parameters,
            &request,
            &inputs,
            &provenance,
            "node",
        )
        .unwrap();
        let second = build_test_key(
            &descriptor,
            &execution,
            &second_parameters,
            &request,
            &inputs,
            &provenance,
            "node",
        )
        .unwrap();
        assert_ne!(first, second);
    }

    #[test]
    fn cache_policy_requires_explicit_opt_in() {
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
        assert_eq!(
            build_test_key_with_options(TestKeyOptions {
                descriptor: &descriptor,
                execution: &execution,
                parameters: &parameters,
                request: &request,
                inputs: &inputs,
                provenance: &provenance,
                node_id: "node",
                cache_policy: KernelCachePolicy::Never,
                temporal_window: TemporalWindow::default(),
                project_timebase: &Rational {
                    numerator: 30,
                    denominator: 1,
                },
            })
            .unwrap_err(),
            CacheIneligibleReason::PolicyDisabled
        );
    }

    #[test]
    fn temporal_window_and_execution_semantics_change_the_cache_key() {
        let descriptor = test_descriptor(KernelDeterminism::Deterministic);
        let execution = ExecutionSemantics::Temporal {
            lookback_ticks: 1,
            lookahead_ticks: 0,
        };
        let parameters = Map::new();
        let request = EvaluationRequest::At {
            time: MediaTime {
                ticks: 10,
                timebase: Rational {
                    numerator: 30,
                    denominator: 1,
                },
            },
        };
        let inputs = BTreeMap::new();
        let provenance = BTreeMap::new();
        let timebase = Rational {
            numerator: 30,
            denominator: 1,
        };
        let baseline = build_test_key_with_options(TestKeyOptions {
            descriptor: &descriptor,
            execution: &execution,
            parameters: &parameters,
            request: &request,
            inputs: &inputs,
            provenance: &provenance,
            node_id: "node",
            cache_policy: KernelCachePolicy::Pure,
            temporal_window: TemporalWindow {
                lookback_ticks: 1,
                lookahead_ticks: 0,
            },
            project_timebase: &timebase,
        })
        .unwrap();
        let window_changed = build_test_key_with_options(TestKeyOptions {
            descriptor: &descriptor,
            execution: &execution,
            parameters: &parameters,
            request: &request,
            inputs: &inputs,
            provenance: &provenance,
            node_id: "node",
            cache_policy: KernelCachePolicy::Pure,
            temporal_window: TemporalWindow {
                lookback_ticks: 2,
                lookahead_ticks: 0,
            },
            project_timebase: &timebase,
        })
        .unwrap();
        let execution_changed = ExecutionSemantics::Temporal {
            lookback_ticks: 2,
            lookahead_ticks: 0,
        };
        let semantics_changed = build_test_key_with_options(TestKeyOptions {
            descriptor: &descriptor,
            execution: &execution_changed,
            parameters: &parameters,
            request: &request,
            inputs: &inputs,
            provenance: &provenance,
            node_id: "node",
            cache_policy: KernelCachePolicy::Pure,
            temporal_window: TemporalWindow {
                lookback_ticks: 1,
                lookahead_ticks: 0,
            },
            project_timebase: &timebase,
        })
        .unwrap();
        assert_ne!(baseline, window_changed);
        assert_ne!(baseline, semantics_changed);
    }

    #[test]
    fn capability_requirements_and_node_definition_versions_change_the_key() {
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
        let descriptor = test_descriptor(KernelDeterminism::Deterministic);
        let baseline = build_test_key(
            &descriptor,
            &execution,
            &parameters,
            &request,
            &inputs,
            &provenance,
            "node",
        )
        .unwrap();

        let mut capability_changed = test_descriptor(KernelDeterminism::Deterministic);
        capability_changed
            .capabilities
            .push(aevum_core::CapabilityRequirement {
                id: "gpu.compute".to_owned(),
                version: 1,
                optional: false,
            });
        let capability_key = build_test_key(
            &capability_changed,
            &execution,
            &parameters,
            &request,
            &inputs,
            &provenance,
            "node",
        )
        .unwrap();

        let mut definition_changed = test_descriptor(KernelDeterminism::Deterministic);
        definition_changed.key.node_definition_version += 1;
        let definition_key = build_test_key(
            &definition_changed,
            &execution,
            &parameters,
            &request,
            &inputs,
            &provenance,
            "node",
        )
        .unwrap();

        assert_ne!(baseline, capability_key);
        assert_ne!(baseline, definition_key);
    }

    #[test]
    fn frame_and_audio_sample_requests_encode_all_output_affecting_fields() {
        let timestamp = MediaTime {
            ticks: 0,
            timebase: Rational {
                numerator: 48_000,
                denominator: 1,
            },
        };
        let duration_one = MediaTime {
            ticks: 1,
            timebase: Rational {
                numerator: 48_000,
                denominator: 1,
            },
        };
        let duration_two = MediaTime {
            ticks: 2,
            timebase: Rational {
                numerator: 48_000,
                denominator: 1,
            },
        };
        let mut frame_one = Encoder::default();
        let mut frame_two = Encoder::default();
        encode_request(
            &mut frame_one,
            &EvaluationRequest::Frame {
                timestamp: timestamp.clone(),
                duration: duration_one,
            },
        )
        .unwrap();
        encode_request(
            &mut frame_two,
            &EvaluationRequest::Frame {
                timestamp: timestamp.clone(),
                duration: duration_two,
            },
        )
        .unwrap();
        assert_ne!(frame_one.finish(), frame_two.finish());

        let mut rate_one = Encoder::default();
        let mut rate_two = Encoder::default();
        encode_request(
            &mut rate_one,
            &EvaluationRequest::AudioSamples {
                timestamp: timestamp.clone(),
                sample_rate: 48_000,
                frames: 1,
            },
        )
        .unwrap();
        encode_request(
            &mut rate_two,
            &EvaluationRequest::AudioSamples {
                timestamp: timestamp.clone(),
                sample_rate: 44_100,
                frames: 1,
            },
        )
        .unwrap();
        assert_ne!(rate_one.finish(), rate_two.finish());

        let mut count_one = Encoder::default();
        let mut count_two = Encoder::default();
        encode_request(
            &mut count_one,
            &EvaluationRequest::AudioSamples {
                timestamp: timestamp.clone(),
                sample_rate: 48_000,
                frames: 1,
            },
        )
        .unwrap();
        encode_request(
            &mut count_two,
            &EvaluationRequest::AudioSamples {
                timestamp,
                sample_rate: 48_000,
                frames: 2,
            },
        )
        .unwrap();
        assert_ne!(count_one.finish(), count_two.finish());
    }

    #[test]
    fn audio_descriptor_fields_change_the_media_fingerprint() {
        let fingerprint = |descriptor: crate::AudioDescriptor, planes: Vec<crate::BufferView>| {
            let audio = crate::AudioBlock::new(
                descriptor,
                1,
                MediaTime {
                    ticks: 0,
                    timebase: Rational {
                        numerator: 48_000,
                        denominator: 1,
                    },
                },
                planes,
            )
            .unwrap();
            let mut encoder = Encoder::default();
            encode_media_value(&mut encoder, &MediaValue::AudioBlock(audio)).unwrap();
            encoder.finish()
        };

        let baseline = fingerprint(
            crate::AudioDescriptor {
                sample_rate: 48_000,
                channel_layout: AudioChannelLayout::Stereo,
                sample_format: AudioSampleFormat::F32,
                interleaved: true,
            },
            vec![cpu_view(&[0; 8])],
        );
        let different_rate = fingerprint(
            crate::AudioDescriptor {
                sample_rate: 44_100,
                channel_layout: AudioChannelLayout::Stereo,
                sample_format: AudioSampleFormat::F32,
                interleaved: true,
            },
            vec![cpu_view(&[0; 8])],
        );
        let different_layout = fingerprint(
            crate::AudioDescriptor {
                sample_rate: 48_000,
                channel_layout: AudioChannelLayout::Discrete(2),
                sample_format: AudioSampleFormat::F32,
                interleaved: true,
            },
            vec![cpu_view(&[0; 8])],
        );
        let different_format = fingerprint(
            crate::AudioDescriptor {
                sample_rate: 48_000,
                channel_layout: AudioChannelLayout::Stereo,
                sample_format: AudioSampleFormat::I32,
                interleaved: true,
            },
            vec![cpu_view(&[0; 8])],
        );
        let different_interleaving = fingerprint(
            crate::AudioDescriptor {
                sample_rate: 48_000,
                channel_layout: AudioChannelLayout::Stereo,
                sample_format: AudioSampleFormat::F32,
                interleaved: false,
            },
            vec![cpu_view(&[0; 4]), cpu_view(&[0; 4])],
        );

        assert_ne!(baseline, different_rate);
        assert_ne!(baseline, different_layout);
        assert_ne!(baseline, different_format);
        assert_ne!(baseline, different_interleaving);
    }

    #[test]
    fn geometry_topology_attributes_and_indices_change_the_fingerprint() {
        let fingerprint = |topology: PrimitiveTopology,
                           semantic: crate::AttributeSemantic,
                           vertex_count: u64,
                           index_format: Option<IndexFormat>| {
            let attribute = crate::GeometryAttribute {
                semantic,
                components: 3,
                format: ComponentFormat::F32,
                offset: 0,
                stride: 12,
                buffer: cpu_view(&vec![0; usize::try_from(vertex_count * 12).unwrap()]),
            };
            let indices = index_format.map(|format| crate::IndexBuffer {
                format,
                count: 1,
                buffer: cpu_view(&vec![0; format.bytes_per_index() as usize]),
            });
            let geometry =
                GeometryBuffer::new(topology, vertex_count, vec![attribute], indices).unwrap();
            let mut encoder = Encoder::default();
            encode_media_value(&mut encoder, &MediaValue::Geometry(geometry)).unwrap();
            encoder.finish()
        };

        let baseline = fingerprint(
            PrimitiveTopology::Points,
            crate::AttributeSemantic::Position,
            1,
            None,
        );
        let different_topology = fingerprint(
            PrimitiveTopology::Lines,
            crate::AttributeSemantic::Position,
            1,
            None,
        );
        let different_semantic = fingerprint(
            PrimitiveTopology::Points,
            crate::AttributeSemantic::Normal,
            1,
            None,
        );
        let different_vertex_count = fingerprint(
            PrimitiveTopology::Points,
            crate::AttributeSemantic::Position,
            2,
            None,
        );
        let with_u16_indices = fingerprint(
            PrimitiveTopology::Points,
            crate::AttributeSemantic::Position,
            1,
            Some(IndexFormat::U16),
        );
        let with_u32_indices = fingerprint(
            PrimitiveTopology::Points,
            crate::AttributeSemantic::Position,
            1,
            Some(IndexFormat::U32),
        );

        assert_ne!(baseline, different_topology);
        assert_ne!(baseline, different_semantic);
        assert_ne!(baseline, different_vertex_count);
        assert_ne!(baseline, with_u16_indices);
        assert_ne!(with_u16_indices, with_u32_indices);
    }

    #[test]
    fn video_timing_and_custom_media_metadata_change_the_fingerprint() {
        let image = test_image(TransferFunction::Srgb);
        let timebase = Rational {
            numerator: 30,
            denominator: 1,
        };
        let make_video = |timestamp_ticks| {
            MediaValue::VideoFrame(
                crate::VideoFrame::new(
                    image.clone(),
                    MediaTime {
                        ticks: timestamp_ticks,
                        timebase: timebase.clone(),
                    },
                    MediaTime {
                        ticks: 1,
                        timebase: timebase.clone(),
                    },
                )
                .unwrap(),
            )
        };
        let mut first_video = Encoder::default();
        let mut second_video = Encoder::default();
        encode_media_value(&mut first_video, &make_video(0)).unwrap();
        encode_media_value(&mut second_video, &make_video(1)).unwrap();
        assert_ne!(first_video.finish(), second_video.finish());

        let make_scene = |version| {
            MediaValue::VectorScene(crate::VectorScene {
                version,
                commands: cpu_view(&[1, 2, 3]),
            })
        };
        let mut scene_v1 = Encoder::default();
        let mut scene_v2 = Encoder::default();
        encode_media_value(&mut scene_v1, &make_scene(1)).unwrap();
        encode_media_value(&mut scene_v2, &make_scene(2)).unwrap();
        assert_ne!(scene_v1.finish(), scene_v2.finish());

        let make_custom = |type_id: &str, version| {
            MediaValue::Custom(crate::CustomPayload {
                type_id: type_id.to_owned(),
                version,
                buffer: cpu_view(&[4, 5, 6]),
            })
        };
        let mut custom_type_a = Encoder::default();
        let mut custom_type_b = Encoder::default();
        encode_media_value(&mut custom_type_a, &make_custom("test.a", 1)).unwrap();
        encode_media_value(&mut custom_type_b, &make_custom("test.b", 1)).unwrap();
        assert_ne!(custom_type_a.finish(), custom_type_b.finish());

        let mut custom_v1 = Encoder::default();
        let mut custom_v2 = Encoder::default();
        encode_media_value(&mut custom_v1, &make_custom("test.a", 1)).unwrap();
        encode_media_value(&mut custom_v2, &make_custom("test.a", 2)).unwrap();
        assert_ne!(custom_v1.finish(), custom_v2.finish());
    }


    #[test]
    fn image_descriptor_and_plane_layout_fields_change_the_fingerprint() {
        let make_image = |descriptor: crate::ImageDescriptor,
                          row_stride: u64,
                          pixel_stride: u32,
                          bytes: &[u8]| {
            let plane = crate::ImagePlane {
                buffer: cpu_view(bytes),
                width: descriptor.width,
                height: descriptor.height,
                row_stride,
                pixel_stride,
            };
            ImageFrame::new(descriptor, vec![plane]).unwrap()
        };
        let fingerprint = |image: ImageFrame| {
            let mut encoder = Encoder::default();
            encode_media_value(&mut encoder, &MediaValue::Image(image)).unwrap();
            encoder.finish()
        };

        let baseline_descriptor = crate::ImageDescriptor {
            width: 1,
            height: 1,
            pixel_format: PixelFormat::Rgba8,
            color: ColorEncoding {
                primaries: ColorPrimaries::Bt709,
                transfer: TransferFunction::Srgb,
                matrix: MatrixCoefficients::Identity,
                range: ColorRange::Full,
            },
            alpha_mode: crate::AlphaMode::Straight,
        };
        let baseline = fingerprint(make_image(
            baseline_descriptor.clone(),
            4,
            4,
            &[1, 2, 3, 4],
        ));

        let mut dimensions = baseline_descriptor.clone();
        dimensions.width = 2;
        let different_dimensions = fingerprint(make_image(dimensions, 8, 4, &[1; 8]));

        let mut primaries = baseline_descriptor.clone();
        primaries.color.primaries = ColorPrimaries::Bt2020;
        let different_primaries = fingerprint(make_image(primaries, 4, 4, &[1, 2, 3, 4]));

        let mut range = baseline_descriptor.clone();
        range.color.range = ColorRange::Limited;
        let different_range = fingerprint(make_image(range, 4, 4, &[1, 2, 3, 4]));

        let mut alpha = baseline_descriptor.clone();
        alpha.alpha_mode = crate::AlphaMode::Premultiplied;
        let different_alpha = fingerprint(make_image(alpha, 4, 4, &[1, 2, 3, 4]));

        let mut pixel_format = baseline_descriptor.clone();
        pixel_format.pixel_format = PixelFormat::Rgba16Float;
        let different_pixel_format = fingerprint(make_image(pixel_format, 8, 8, &[1; 8]));

        let different_row_stride = fingerprint(make_image(
            baseline_descriptor.clone(),
            8,
            4,
            &[1; 8],
        ));
        let different_pixel_stride = fingerprint(make_image(
            baseline_descriptor.clone(),
            8,
            8,
            &[1; 8],
        ));

        let yuv_image = |matrix| {
            ImageFrame::new(
                crate::ImageDescriptor {
                    width: 1,
                    height: 1,
                    pixel_format: PixelFormat::Nv12,
                    color: ColorEncoding {
                        primaries: ColorPrimaries::Bt709,
                        transfer: TransferFunction::Bt1886,
                        matrix,
                        range: ColorRange::Limited,
                    },
                    alpha_mode: crate::AlphaMode::None,
                },
                vec![
                    crate::ImagePlane {
                        buffer: cpu_view(&[1]),
                        width: 1,
                        height: 1,
                        row_stride: 1,
                        pixel_stride: 1,
                    },
                    crate::ImagePlane {
                        buffer: cpu_view(&[2, 3]),
                        width: 1,
                        height: 1,
                        row_stride: 2,
                        pixel_stride: 2,
                    },
                ],
            )
            .unwrap()
        };
        let mut matrix_one = Encoder::default();
        let mut matrix_two = Encoder::default();
        encode_media_value(
            &mut matrix_one,
            &MediaValue::Image(yuv_image(MatrixCoefficients::Bt709)),
        )
        .unwrap();
        encode_media_value(
            &mut matrix_two,
            &MediaValue::Image(yuv_image(MatrixCoefficients::Bt601)),
        )
        .unwrap();

        assert_ne!(baseline, different_dimensions);
        assert_ne!(baseline, different_primaries);
        assert_ne!(baseline, different_range);
        assert_ne!(baseline, different_alpha);
        assert_ne!(baseline, different_pixel_format);
        assert_ne!(baseline, different_row_stride);
        assert_ne!(baseline, different_pixel_stride);
        assert_ne!(matrix_one.finish(), matrix_two.finish());
    }

    #[test]
    fn geometry_attribute_layout_fields_change_the_fingerprint() {
        let fingerprint = |components: u8,
                           format: ComponentFormat,
                           offset: u64,
                           stride: u64,
                           bytes: &[u8]| {
            let geometry = GeometryBuffer::new(
                PrimitiveTopology::Points,
                1,
                vec![crate::GeometryAttribute {
                    semantic: crate::AttributeSemantic::Position,
                    components,
                    format,
                    offset,
                    stride,
                    buffer: cpu_view(bytes),
                }],
                None,
            )
            .unwrap();
            let mut encoder = Encoder::default();
            encode_media_value(&mut encoder, &MediaValue::Geometry(geometry)).unwrap();
            encoder.finish()
        };

        let baseline = fingerprint(3, ComponentFormat::F32, 0, 12, &[0; 12]);
        let different_components = fingerprint(2, ComponentFormat::F32, 0, 8, &[0; 8]);
        let different_format = fingerprint(3, ComponentFormat::F64, 0, 24, &[0; 24]);
        let different_offset = fingerprint(3, ComponentFormat::F32, 4, 12, &[0; 16]);
        let different_stride = fingerprint(3, ComponentFormat::F32, 0, 16, &[0; 16]);

        assert_ne!(baseline, different_components);
        assert_ne!(baseline, different_format);
        assert_ne!(baseline, different_offset);
        assert_ne!(baseline, different_stride);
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
