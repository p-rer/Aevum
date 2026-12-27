use std::{any::Any, fmt, future::Future, ops::Range, pin::Pin, sync::Arc};

use crate::CancellationToken;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BufferError {
    pub code: &'static str,
    pub message: String,
}

pub type BackendResourceFuture<'a> =
    Pin<Box<dyn Future<Output = Result<(), BufferError>> + Send + 'a>>;

/// Opaque backend-owned storage with an explicit completion boundary.
pub trait BackendResource: fmt::Debug + Send + Sync {
    fn backend_id(&self) -> &str;
    fn byte_len(&self) -> u64;

    /// Returns the current completion state without blocking.
    fn is_ready(&self) -> bool;

    /// Resolves only when the resource is safe for downstream consumption.
    ///
    /// Implementations must avoid busy-waiting and observe cancellation. Cancellation
    /// should return a BufferError with code backend_resource_wait_cancelled.
    fn wait_ready<'a>(&'a self, cancellation: CancellationToken) -> BackendResourceFuture<'a>;

    fn as_any(&self) -> &dyn Any;
}

#[derive(Clone)]
enum BufferStorage {
    Cpu(Arc<[u8]>),
    Backend(Arc<dyn BackendResource>),
}

#[derive(Clone)]
pub struct Buffer {
    storage: BufferStorage,
}

impl fmt::Debug for Buffer {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("Buffer")
            .field("byte_len", &self.byte_len())
            .field("backend_id", &self.backend_id())
            .finish()
    }
}

impl Buffer {
    pub fn from_cpu(bytes: impl Into<Arc<[u8]>>) -> Self {
        Self {
            storage: BufferStorage::Cpu(bytes.into()),
        }
    }

    pub fn from_backend(resource: Arc<dyn BackendResource>) -> Self {
        Self {
            storage: BufferStorage::Backend(resource),
        }
    }

    pub fn byte_len(&self) -> u64 {
        match &self.storage {
            BufferStorage::Cpu(bytes) => bytes.len() as u64,
            BufferStorage::Backend(resource) => resource.byte_len(),
        }
    }

    pub fn backend_id(&self) -> Option<&str> {
        match &self.storage {
            BufferStorage::Cpu(_) => None,
            BufferStorage::Backend(resource) => Some(resource.backend_id()),
        }
    }

    pub fn is_ready(&self) -> bool {
        match &self.storage {
            BufferStorage::Cpu(_) => true,
            BufferStorage::Backend(resource) => resource.is_ready(),
        }
    }

    /// Waits for backend completion without mapping or copying the resource.
    pub async fn wait_ready(&self, cancellation: CancellationToken) -> Result<(), BufferError> {
        match &self.storage {
            BufferStorage::Cpu(_) => Ok(()),
            BufferStorage::Backend(resource) => resource.wait_ready(cancellation).await,
        }
    }

    pub fn cpu_bytes(&self) -> Option<&[u8]> {
        match &self.storage {
            BufferStorage::Cpu(bytes) => Some(bytes),
            BufferStorage::Backend(_) => None,
        }
    }

    pub fn backend_resource(&self) -> Option<&dyn BackendResource> {
        match &self.storage {
            BufferStorage::Cpu(_) => None,
            BufferStorage::Backend(resource) => Some(resource.as_ref()),
        }
    }

    pub fn view(&self, offset: u64, length: u64) -> Result<BufferView, BufferError> {
        BufferView::new(self.clone(), offset, length)
    }
}

#[derive(Debug, Clone)]
pub struct BufferView {
    buffer: Buffer,
    offset: u64,
    length: u64,
}

impl BufferView {
    pub fn new(buffer: Buffer, offset: u64, length: u64) -> Result<Self, BufferError> {
        let end = offset.checked_add(length).ok_or_else(|| BufferError {
            code: "buffer_range_overflow",
            message: "Buffer view range overflows u64.".to_owned(),
        })?;
        if end > buffer.byte_len() {
            return Err(BufferError {
                code: "buffer_view_out_of_bounds",
                message: format!(
                    "Buffer view range {}..{} exceeds buffer length {}.",
                    offset,
                    end,
                    buffer.byte_len()
                ),
            });
        }
        Ok(Self {
            buffer,
            offset,
            length,
        })
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }

    /// Returns the logical length of this view.
    pub fn byte_len(&self) -> u64 {
        self.length
    }

    /// Returns the backing resource's full declared byte length, not this view's logical length.
    ///
    /// For backend resources this is the backend-reported length; it never waits or maps.
    pub fn backing_byte_len(&self) -> u64 {
        self.buffer.byte_len()
    }

    pub fn backend_id(&self) -> Option<&str> {
        self.buffer.backend_id()
    }

    pub fn is_ready(&self) -> bool {
        self.buffer.is_ready()
    }

    /// Waits for the parent backend resource to become safe for consumption.
    pub async fn wait_ready(&self, cancellation: CancellationToken) -> Result<(), BufferError> {
        self.buffer.wait_ready(cancellation).await
    }

    pub fn cpu_bytes(&self) -> Option<&[u8]> {
        let bytes = self.buffer.cpu_bytes()?;
        let range = self.range().ok()?;
        bytes.get(range)
    }

    /// Returns a process-local identity for CPU backing-allocation accounting only.
    ///
    /// The pointer must never be serialized or used as a cache key. A retained BufferView
    /// keeps the allocation alive, preventing pointer reuse while it is indexed by the store.
    pub(crate) fn cpu_backing_identity(&self) -> Option<(usize, u64)> {
        let BufferStorage::Cpu(bytes) = &self.buffer.storage else {
            return None;
        };
        (!bytes.is_empty()).then(|| (bytes.as_ptr() as usize, bytes.len() as u64))
    }

    pub fn backend_resource(&self) -> Option<&dyn BackendResource> {
        self.buffer.backend_resource()
    }

    fn range(&self) -> Result<Range<usize>, BufferError> {
        let start = usize::try_from(self.offset).map_err(|_| BufferError {
            code: "buffer_range_not_addressable",
            message: "Buffer offset cannot fit in usize.".to_owned(),
        })?;
        let end_u64 = self
            .offset
            .checked_add(self.length)
            .ok_or_else(|| BufferError {
                code: "buffer_range_overflow",
                message: "Buffer view range overflows u64.".to_owned(),
            })?;
        let end = usize::try_from(end_u64).map_err(|_| BufferError {
            code: "buffer_range_not_addressable",
            message: "Buffer end cannot fit in usize.".to_owned(),
        })?;
        Ok(start..end)
    }
}

#[cfg(test)]
mod tests {
    use std::{
        any::Any,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use super::*;

    #[derive(Debug)]
    struct OpaqueResource {
        wait_calls: AtomicUsize,
    }

    impl BackendResource for OpaqueResource {
        fn backend_id(&self) -> &str {
            "test.opaque"
        }

        fn byte_len(&self) -> u64 {
            64
        }

        fn is_ready(&self) -> bool {
            false
        }

        fn wait_ready<'a>(&'a self, _cancellation: CancellationToken) -> BackendResourceFuture<'a> {
            self.wait_calls.fetch_add(1, Ordering::Relaxed);
            Box::pin(std::future::pending::<Result<(), BufferError>>())
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    #[test]
    fn cpu_view_reports_logical_and_backing_lengths_separately() {
        let buffer = Buffer::from_cpu(Arc::<[u8]>::from(vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9]));
        let view = buffer.view(3, 4).unwrap();

        assert_eq!(view.offset(), 3);
        assert_eq!(view.byte_len(), 4);
        assert_eq!(view.backing_byte_len(), 10);
        assert_eq!(view.cpu_bytes(), Some(&[3, 4, 5, 6][..]));
    }

    #[test]
    fn cpu_backing_identity_is_shared_by_views_and_distinct_between_allocations() {
        let first = Buffer::from_cpu(Arc::<[u8]>::from(vec![1, 2, 3, 4]));
        let first_view = first.view(0, 2).unwrap();
        let second_view = first.view(2, 2).unwrap();
        let second = Buffer::from_cpu(Arc::<[u8]>::from(vec![1, 2, 3, 4]));
        let second_allocation_view = second.view(0, 4).unwrap();

        let first_identity = first_view.cpu_backing_identity().unwrap();
        assert_eq!(first_identity, second_view.cpu_backing_identity().unwrap());
        assert_eq!(first_identity.1, 4);
        assert_ne!(
            first_identity.0,
            second_allocation_view.cpu_backing_identity().unwrap().0
        );
    }

    #[test]
    fn backend_view_reports_declared_backing_length_without_waiting() {
        let resource = Arc::new(OpaqueResource {
            wait_calls: AtomicUsize::new(0),
        });
        let buffer = Buffer::from_backend(resource.clone());
        let view = buffer.view(8, 16).unwrap();

        assert_eq!(view.offset(), 8);
        assert_eq!(view.byte_len(), 16);
        assert_eq!(view.backing_byte_len(), 64);
        assert_eq!(view.backend_id(), Some("test.opaque"));
        assert_eq!(resource.wait_calls.load(Ordering::Relaxed), 0);
    }
}
