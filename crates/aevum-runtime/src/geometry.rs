use std::collections::HashSet;

use serde::Serialize;

use crate::{BufferError, BufferView};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PrimitiveTopology {
    Points,
    Lines,
    LineStrip,
    Triangles,
    TriangleStrip,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum AttributeSemantic {
    Position,
    Normal,
    Tangent,
    TexCoord(u8),
    Color(u8),
    Custom(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ComponentFormat {
    F16,
    F32,
    F64,
    I8,
    U8,
    I16,
    U16,
    I32,
    U32,
}

impl ComponentFormat {
    pub fn bytes_per_component(self) -> u64 {
        match self {
            Self::F16 | Self::I16 | Self::U16 => 2,
            Self::F32 | Self::I32 | Self::U32 => 4,
            Self::F64 => 8,
            Self::I8 | Self::U8 => 1,
        }
    }
}

#[derive(Debug, Clone)]
pub struct GeometryAttribute {
    pub semantic: AttributeSemantic,
    pub components: u8,
    pub format: ComponentFormat,
    pub offset: u64,
    pub stride: u64,
    pub buffer: BufferView,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexFormat {
    U16,
    U32,
}

impl IndexFormat {
    pub fn bytes_per_index(self) -> u64 {
        match self {
            Self::U16 => 2,
            Self::U32 => 4,
        }
    }
}

#[derive(Debug, Clone)]
pub struct IndexBuffer {
    pub format: IndexFormat,
    pub count: u64,
    pub buffer: BufferView,
}

#[derive(Debug, Clone)]
pub struct GeometryBuffer {
    topology: PrimitiveTopology,
    vertex_count: u64,
    attributes: Vec<GeometryAttribute>,
    indices: Option<IndexBuffer>,
}

impl GeometryBuffer {
    pub fn new(
        topology: PrimitiveTopology,
        vertex_count: u64,
        attributes: Vec<GeometryAttribute>,
        indices: Option<IndexBuffer>,
    ) -> Result<Self, BufferError> {
        if vertex_count == 0 || attributes.is_empty() {
            return Err(BufferError {
                code: "invalid_geometry_dimensions",
                message: "Geometry requires at least one vertex and one attribute.".to_owned(),
            });
        }

        let mut semantics = HashSet::with_capacity(attributes.len());
        for attribute in &attributes {
            if attribute.components == 0 || attribute.components > 4 {
                return Err(BufferError {
                    code: "invalid_geometry_attribute",
                    message: format!(
                        "Attribute {:?} must have between one and four components.",
                        attribute.semantic
                    ),
                });
            }
            if !semantics.insert(attribute.semantic.clone()) {
                return Err(BufferError {
                    code: "duplicate_geometry_attribute",
                    message: format!("Attribute {:?} is duplicated.", attribute.semantic),
                });
            }
            let element_size = u64::from(attribute.components)
                .checked_mul(attribute.format.bytes_per_component())
                .ok_or_else(|| BufferError {
                    code: "geometry_buffer_size_overflow",
                    message: "Geometry attribute element size overflows u64.".to_owned(),
                })?;
            if attribute.stride < element_size {
                return Err(BufferError {
                    code: "invalid_geometry_attribute_stride",
                    message: format!(
                        "Attribute {:?} stride {} is smaller than its element size {}.",
                        attribute.semantic, attribute.stride, element_size
                    ),
                });
            }
            let last_vertex_offset = (vertex_count - 1)
                .checked_mul(attribute.stride)
                .and_then(|offset| offset.checked_add(attribute.offset))
                .and_then(|offset| offset.checked_add(element_size))
                .ok_or_else(|| BufferError {
                    code: "geometry_buffer_size_overflow",
                    message: "Geometry attribute range overflows u64.".to_owned(),
                })?;
            if last_vertex_offset > attribute.buffer.byte_len() {
                return Err(BufferError {
                    code: "geometry_attribute_buffer_too_small",
                    message: format!(
                        "Attribute {:?} requires {} bytes, buffer contains {}.",
                        attribute.semantic,
                        last_vertex_offset,
                        attribute.buffer.byte_len()
                    ),
                });
            }
        }

        if let Some(index_buffer) = &indices {
            if index_buffer.count == 0 {
                return Err(BufferError {
                    code: "invalid_index_count",
                    message: "Index buffer count must be positive.".to_owned(),
                });
            }
            let required = index_buffer
                .count
                .checked_mul(index_buffer.format.bytes_per_index())
                .ok_or_else(|| BufferError {
                    code: "geometry_buffer_size_overflow",
                    message: "Index buffer size overflows u64.".to_owned(),
                })?;
            if index_buffer.buffer.byte_len() < required {
                return Err(BufferError {
                    code: "index_buffer_too_small",
                    message: format!(
                        "Index buffer has {} bytes, requires at least {required}.",
                        index_buffer.buffer.byte_len()
                    ),
                });
            }
        }

        Ok(Self {
            topology,
            vertex_count,
            attributes,
            indices,
        })
    }

    pub fn topology(&self) -> PrimitiveTopology {
        self.topology
    }

    pub fn vertex_count(&self) -> u64 {
        self.vertex_count
    }

    pub fn attributes(&self) -> &[GeometryAttribute] {
        &self.attributes
    }

    pub fn indices(&self) -> Option<&IndexBuffer> {
        self.indices.as_ref()
    }
}
