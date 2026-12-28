//! Error manipulations.

use std::error::Error;
use std::ffi::{self, CStr};
use std::fmt;
use std::ptr;
use std::sync::Arc;

use rdkafka_sys as rdsys;
use rdkafka_sys::types::*;

use crate::util::{KafkaDrop, NativePtr};

// Re-export rdkafka error code
pub use rdsys::types::RDKafkaErrorCode;

/// Kafka result.
pub type KafkaResult<T> = Result<T, KafkaError>;

/// Verify if the value represents an error condition.
///
/// Some librdkafka codes are informational, rather than true errors.
pub trait IsError {
    /// Reports whether the value represents an error.
    fn is_error(&self) -> bool;
}

impl IsError for RDKafkaRespErr {
    fn is_error(&self) -> bool {
        *self != RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR
    }
}

impl IsError for RDKafkaConfRes {
    fn is_error(&self) -> bool {
        *self != RDKafkaConfRes::RD_KAFKA_CONF_OK
    }
}

impl IsError for RDKafkaError {
    fn is_error(&self) -> bool {
        self.0.is_some()
    }
}

/// Native rdkafka error.
#[derive(Clone)]
pub struct RDKafkaError(
    Option<Arc<NativePtr<rdsys::rd_kafka_error_t>>>,
    Result<Option<Arc<BrokerReply>>, Box<KafkaError>>,
);

unsafe impl KafkaDrop for rdsys::rd_kafka_error_t {
    const TYPE: &'static str = "error";
    const DROP: unsafe extern "C" fn(*mut Self) = rdsys::rd_kafka_error_destroy;
}

unsafe impl Send for RDKafkaError {}
unsafe impl Sync for RDKafkaError {}

/// The demand that first exceeded a client handle population.
#[derive(Debug, PartialEq, Eq)]
pub struct Population<'a> {
    /// Places already held at admission.
    pub held: u32,
    /// Additional places requested.
    pub requested: u32,
    /// Topic or broker host.
    pub name: &'a CStr,
    /// Desired partition or known node ID.
    pub id: Option<i32>,
    /// Broker port, zero for partition admissions.
    pub port: u16,
    /// Whether this is a topic partition count increase.
    pub growth: bool,
}

impl RDKafkaError {
    pub(crate) unsafe fn from_ptr(ptr: *mut rdsys::rd_kafka_error_t) -> RDKafkaError {
        let reply = BrokerReply::from_ptr(rdsys::rd_kafka_error_broker_reply(ptr))
            .map(|reply| reply.map(Arc::new))
            .map_err(Box::new);
        RDKafkaError(NativePtr::from_ptr(ptr).map(Arc::new), reply)
    }

    /// Returns the winning fatal admission, borrowed from this error.
    pub fn population(&self) -> Option<Population<'_>> {
        // The native error owns both the snapshot and its terminated name.
        let value = unsafe { rdsys::rd_kafka_error_population(self.ptr()).as_ref()? };
        Some(Population {
            held: value.held as u32,
            requested: value.requested as u32,
            name: unsafe { CStr::from_ptr(value.name) },
            id: (value.id != -1).then_some(value.id),
            port: value.port,
            growth: value.growth != 0,
        })
    }

    /// Returns this result's decoded reply, or its retained malformed-field refusal.
    pub fn broker_reply(&self) -> KafkaResult<Option<&BrokerReply>> {
        match &self.1 {
            Ok(reply) => Ok(reply.as_deref()),
            Err(error) => Err((**error).clone()),
        }
    }

    pub(crate) unsafe fn from_result(
        code: RDKafkaRespErr,
        message: *const libc::c_char,
        reply: *const rdsys::rd_kafka_broker_reply_t,
    ) -> Self {
        let message = if message.is_null() {
            rdsys::rd_kafka_err2str(code)
        } else {
            message
        };
        let ptr = rdsys::rd_kafka_error_new(code, b"%s\0".as_ptr().cast(), message);
        let mut error = Self::from_ptr(ptr);
        error.1 = BrokerReply::from_ptr(reply)
            .map(|reply| reply.map(Arc::new))
            .map_err(Box::new);
        error
    }

    fn ptr(&self) -> *const rdsys::rd_kafka_error_t {
        match &self.0 {
            None => ptr::null(),
            Some(p) => p.ptr(),
        }
    }

    /// Returns the error code or [`RDKafkaErrorCode::NoError`] if the error is
    /// null.
    pub fn code(&self) -> RDKafkaErrorCode {
        unsafe { rdsys::rd_kafka_error_code(self.ptr()).into() }
    }

    /// Returns the error code name, e.g., "ERR_UNKNOWN_MEMBER_ID" or an empty
    /// string if the error is null.
    pub fn name(&self) -> String {
        let cstr = unsafe { rdsys::rd_kafka_error_name(self.ptr()) };
        unsafe { CStr::from_ptr(cstr).to_string_lossy().into_owned() }
    }

    /// Returns a human readable error string or an empty string if the error is
    /// null.
    pub fn string(&self) -> String {
        let cstr = unsafe { rdsys::rd_kafka_error_string(self.ptr()) };
        unsafe { CStr::from_ptr(cstr).to_string_lossy().into_owned() }
    }

    /// Reports whether the error is a fatal error.
    ///
    /// A fatal error indicates that the client instance is no longer usable.
    pub fn is_fatal(&self) -> bool {
        unsafe { rdsys::rd_kafka_error_is_fatal(self.ptr()) != 0 }
    }

    /// Reports whether the operation that encountered the error can be retried.
    pub fn is_retriable(&self) -> bool {
        unsafe { rdsys::rd_kafka_error_is_retriable(self.ptr()) != 0 }
    }

    /// Reports whether the error is an abortable transaction error.
    pub fn txn_requires_abort(&self) -> bool {
        unsafe { rdsys::rd_kafka_error_txn_requires_abort(self.ptr()) != 0 }
    }
}

impl PartialEq for RDKafkaError {
    fn eq(&self, other: &RDKafkaError) -> bool {
        self.code() == other.code()
    }
}

impl Eq for RDKafkaError {}

impl fmt::Debug for RDKafkaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RDKafkaError({})", self)
    }
}

impl fmt::Display for RDKafkaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.string())
    }
}

impl Error for RDKafkaError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.1
            .as_ref()
            .err()
            .map(|error| &**error as &(dyn Error + 'static))
    }
}

// TODO: consider using macro

/// An immutable projection of the broker response belonging to this result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BrokerReply {
    /// Kafka request API key.
    pub api_key: i16,
    /// Negotiated API version of this request.
    pub api_version: i16,
    /// Sender's native broker id.
    pub broker_id: i32,
    /// Addressed broker authority.
    pub peer: String,
    /// Key of the decoded result.
    pub target: ReplyTarget,
    /// Original signed wire code, before native normalization.
    pub code: i16,
    /// Actual non-empty broker explanation, without native fallback text.
    pub explanation: Option<String>,
}
/// Scope and key of one decoded broker result.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplyTarget {
    /// Whole request.
    Request,
    /// Topic result.
    Topic(String),
    /// Partition result.
    Partition {
        /// Topic name.
        topic: String,
        /// Partition id.
        partition: i32,
    },
    /// Group result.
    Group(String),
    /// Administrative resource result.
    Resource {
        /// Original wire resource type.
        resource_type: i8,
        /// Resource name.
        name: String,
    },
    /// Authentication outcome, without mechanism bytes.
    Authentication {
        /// Configured SASL mechanism.
        mechanism: String,
    },
}
impl BrokerReply {
    pub(crate) unsafe fn from_ptr(
        ptr: *const rdsys::rd_kafka_broker_reply_t,
    ) -> KafkaResult<Option<Self>> {
        use rdsys::rd_kafka_reply_target_t::*;
        let Some(reply) = ptr.as_ref() else {
            return Ok(None);
        };
        let text = |ptr: *const libc::c_char, len: usize, part| {
            let bytes = if len == 0 {
                &[]
            } else {
                std::slice::from_raw_parts(ptr.cast(), len)
            };
            std::str::from_utf8(bytes)
                .map(str::to_owned)
                .map_err(|_| KafkaError::InvalidResponse { part, error: None })
        };
        let name = text(reply.name, reply.name_size, "reply.name")?;
        let target = match reply.target {
            RD_KAFKA_REPLY_REQUEST => ReplyTarget::Request,
            RD_KAFKA_REPLY_TOPIC => ReplyTarget::Topic(name),
            RD_KAFKA_REPLY_PARTITION => ReplyTarget::Partition {
                topic: name,
                partition: reply.partition,
            },
            RD_KAFKA_REPLY_GROUP => ReplyTarget::Group(name),
            RD_KAFKA_REPLY_RESOURCE => ReplyTarget::Resource {
                resource_type: reply.resource_type,
                name,
            },
            RD_KAFKA_REPLY_AUTHENTICATION => ReplyTarget::Authentication { mechanism: name },
        };
        Ok(Some(Self {
            api_key: reply.api_key,
            api_version: reply.api_version,
            broker_id: reply.broker_id,
            peer: CStr::from_ptr(reply.peer)
                .to_str()
                .map_err(|_| KafkaError::InvalidResponse {
                    part: "reply.peer",
                    error: None,
                })?
                .to_owned(),
            target,
            code: reply.code,
            explanation: if reply.explanation_size > 0 {
                Some(text(
                    reply.explanation,
                    reply.explanation_size,
                    "reply.explanation",
                )?)
            } else {
                None
            },
        }))
    }
}

/// Owned facts from a rejected response header.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResponseFrame {
    /// Original native diagnostic.
    pub detail: String,
    /// Declared response size including the correlation id.
    pub size: u32,
    /// Configured receive.message.max.bytes.
    pub maximum: u32,
    /// Header correlation id, whether matched or not.
    pub correlation_id: i32,
    /// Connected broker address.
    pub peer: String,
    /// Broker id, when known.
    pub broker_id: Option<i32>,
    /// API key and version of a matching outstanding request.
    pub api: Option<(i16, i16)>,
}

/// Represents all possible Kafka errors.
///
/// If applicable, check the underlying [`RDKafkaErrorCode`] to get details.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum KafkaError {
    /// A selected broker response contains invalid UTF-8 in a named field.
    InvalidResponse {
        /// The malformed response field, without its raw contents.
        part: &'static str,
        /// The original native error, when this refusal wraps one.
        error: Option<Box<KafkaError>>,
    },
    /// Native classification with its own original decoded broker reply.
    BrokerReply {
        /// Native classification and diagnostics.
        error: Box<KafkaError>,
        /// The original decoded reply of this result.
        reply: BrokerReply,
    },
    /// Creation of admin operation failed.
    AdminOpCreation(String),
    /// The admin operation itself failed.
    AdminOp(RDKafkaErrorCode),
    /// The client was dropped before the operation completed.
    Canceled,
    /// Invalid client configuration.
    ClientConfig(RDKafkaConfRes, String, String, String),
    /// Client creation failed.
    ClientCreation(String),
    /// Consumer commit failed.
    ConsumerCommit(RDKafkaErrorCode),
    /// Consumer queue close failed.
    ConsumerQueueClose(RDKafkaErrorCode),
    /// Flushing failed
    Flush(RDKafkaErrorCode),
    /// Global error.
    Global(RDKafkaErrorCode),
    /// Group list fetch failed.
    GroupListFetch(RDKafkaErrorCode),
    /// Message consumption failed.
    MessageConsumption(RDKafkaErrorCode),
    /// Message consumption failed with fatal error.
    MessageConsumptionFatal(RDKafkaErrorCode),
    /// Message production error.
    MessageProduction(RDKafkaErrorCode),
    /// Producer queue occupancy at the failed admission.
    ProduceQueueFull {
        /// Byte budget.
        maximum_bytes: u64,
        /// Bytes already held.
        held_bytes: u64,
        /// Additional bytes requested.
        requested_bytes: u64,
        /// Count budget, zero if unlimited.
        maximum_messages: u32,
        /// Messages already held.
        held_messages: u32,
    },
    /// A local size refusal before enqueue.
    ProduceLimit {
        /// Configured message.max.bytes.
        maximum: u64,
        /// Estimated record size in bytes, including framing.
        observed: u64,
    },
    /// Metadata fetch error.
    MetadataFetch(RDKafkaErrorCode),
    /// An oversized response rejected before reading its body.
    ResponseFrame(Box<ResponseFrame>),
    /// Local Metadata refusal including the count reached before parsing stopped.
    MetadataLimit {
        /// Native description.
        detail: String,
        /// Combined topic and partition limit.
        maximum: u64,
        /// First sum above the limit.
        observed: u64,
    },
    /// No message was received.
    NoMessageReceived,
    /// Unexpected null pointer
    Nul(ffi::NulError),
    /// Offset fetch failed.
    OffsetFetch(RDKafkaErrorCode),
    /// End of partition reached.
    PartitionEOF(i32),
    /// Pause/Resume failed.
    PauseResume(String),
    /// Rebalance failed.
    Rebalance(RDKafkaErrorCode),
    /// Seeking a partition failed.
    Seek(String),
    /// The observed overall failure from seeking a partition list.
    SeekPartitions(RDKafkaError),
    /// Setting partition offset failed.
    SetPartitionOffset(RDKafkaErrorCode),
    /// Offset store failed.
    StoreOffset(RDKafkaErrorCode),
    /// Subscription creation failed.
    Subscription(String),
    /// Transaction error.
    Transaction(RDKafkaError),
    /// Mock Cluster error
    MockCluster(RDKafkaErrorCode),
}

impl fmt::Debug for KafkaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KafkaError::InvalidResponse { part, .. } => {
                write!(f, "KafkaError (Malformed response field: {part})")
            }
            KafkaError::BrokerReply { error, .. } => fmt::Debug::fmt(error, f),
            KafkaError::AdminOp(err) => write!(f, "KafkaError (Admin operation error: {})", err),
            KafkaError::AdminOpCreation(err) => {
                write!(f, "KafkaError (Admin operation creation error: {})", err)
            }
            KafkaError::Canceled => write!(f, "KafkaError (Client dropped)"),
            KafkaError::ClientConfig(_, desc, key, value) => write!(
                f,
                "KafkaError (Client config error: {} {} {})",
                desc, key, value
            ),
            KafkaError::ClientCreation(err) => {
                write!(f, "KafkaError (Client creation error: {})", err)
            }
            KafkaError::ConsumerCommit(err) => {
                write!(f, "KafkaError (Consumer commit error: {})", err)
            }
            KafkaError::ConsumerQueueClose(err) => {
                write!(f, "KafkaError (Consumer queue close error: {})", err)
            }
            KafkaError::Flush(err) => write!(f, "KafkaError (Flush error: {})", err),
            KafkaError::Global(err) => write!(f, "KafkaError (Global error: {})", err),
            KafkaError::GroupListFetch(err) => {
                write!(f, "KafkaError (Group list fetch error: {})", err)
            }
            KafkaError::MessageConsumption(err) => {
                write!(f, "KafkaError (Message consumption error: {})", err)
            }
            KafkaError::MessageConsumptionFatal(err) => {
                write!(f, "(Fatal) KafkaError (Message consumption error: {})", err)
            }
            KafkaError::MessageProduction(err) => {
                write!(f, "KafkaError (Message production error: {})", err)
            }
            KafkaError::ProduceLimit { .. } | KafkaError::ProduceQueueFull { .. } => {
                write!(f, "KafkaError ({})", self)
            }
            KafkaError::ResponseFrame(frame) => write!(f, "KafkaError ({})", frame.detail),
            KafkaError::MetadataLimit { detail, .. } => write!(f, "KafkaError ({})", detail),
            KafkaError::MetadataFetch(err) => {
                write!(f, "KafkaError (Metadata fetch error: {})", err)
            }
            KafkaError::NoMessageReceived => {
                write!(f, "No message received within the given poll interval")
            }
            KafkaError::Nul(_) => write!(f, "FFI null error"),
            KafkaError::OffsetFetch(err) => write!(f, "KafkaError (Offset fetch error: {})", err),
            KafkaError::PartitionEOF(part_n) => write!(f, "KafkaError (Partition EOF: {})", part_n),
            KafkaError::PauseResume(err) => {
                write!(f, "KafkaError (Pause/resume error: {})", err)
            }
            KafkaError::Rebalance(err) => write!(f, "KafkaError (Rebalance error: {})", err),
            KafkaError::Seek(err) => write!(f, "KafkaError (Seek error: {})", err),
            KafkaError::SeekPartitions(err) => write!(f, "KafkaError (Seek error: {})", err),
            KafkaError::SetPartitionOffset(err) => {
                write!(f, "KafkaError (Set partition offset error: {})", err)
            }
            KafkaError::StoreOffset(err) => write!(f, "KafkaError (Store offset error: {})", err),
            KafkaError::Subscription(err) => {
                write!(f, "KafkaError (Subscription error: {})", err)
            }
            KafkaError::Transaction(err) => write!(f, "KafkaError (Transaction error: {})", err),
            KafkaError::MockCluster(err) => write!(f, "KafkaError (Mock cluster error: {})", err),
        }
    }
}

impl fmt::Display for KafkaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            KafkaError::InvalidResponse { part, .. } => {
                write!(f, "Malformed response field: {part}")
            }
            KafkaError::BrokerReply { error, .. } => fmt::Display::fmt(error, f),
            KafkaError::AdminOp(err) => write!(f, "Admin operation error: {}", err),
            KafkaError::AdminOpCreation(err) => {
                write!(f, "Admin operation creation error: {}", err)
            }
            KafkaError::Canceled => write!(f, "KafkaError (Client dropped)"),
            KafkaError::ClientConfig(_, desc, key, value) => {
                write!(f, "Client config error: {} {} {}", desc, key, value)
            }
            KafkaError::ClientCreation(err) => write!(f, "Client creation error: {}", err),
            KafkaError::ConsumerCommit(err) => write!(f, "Consumer commit error: {}", err),
            KafkaError::ConsumerQueueClose(err) => write!(f, "Consumer queue close error: {}", err),
            KafkaError::Flush(err) => write!(f, "Flush error: {}", err),
            KafkaError::Global(err) => write!(f, "Global error: {}", err),
            KafkaError::GroupListFetch(err) => write!(f, "Group list fetch error: {}", err),
            KafkaError::MessageConsumption(err) => write!(f, "Message consumption error: {}", err),
            KafkaError::MessageConsumptionFatal(err) => {
                write!(f, "(Fatal) Message consumption error: {}", err)
            }
            KafkaError::MessageProduction(err) => write!(f, "Message production error: {}", err),
            KafkaError::MetadataFetch(err) => write!(f, "Meta data fetch error: {}", err),
            KafkaError::ProduceQueueFull { .. } => write!(f, "Local producer queue full"),
            KafkaError::ProduceLimit { maximum, observed } => write!(
                f,
                "Local record size estimate {observed} bytes exceeds message.max.bytes {maximum}"
            ),
            KafkaError::ResponseFrame(frame) => write!(f, "{}", frame.detail),
            KafkaError::MetadataLimit { detail, .. } => write!(f, "{}", detail),
            KafkaError::NoMessageReceived => {
                write!(f, "No message received within the given poll interval")
            }
            KafkaError::Nul(_) => write!(f, "FFI nul error"),
            KafkaError::OffsetFetch(err) => write!(f, "Offset fetch error: {}", err),
            KafkaError::PartitionEOF(part_n) => write!(f, "Partition EOF: {}", part_n),
            KafkaError::PauseResume(err) => write!(f, "Pause/resume error: {}", err),
            KafkaError::Rebalance(err) => write!(f, "Rebalance error: {}", err),
            KafkaError::Seek(err) => write!(f, "Seek error: {}", err),
            KafkaError::SeekPartitions(err) => write!(f, "Seek error: {}", err),
            KafkaError::SetPartitionOffset(err) => write!(f, "Set partition offset error: {}", err),
            KafkaError::StoreOffset(err) => write!(f, "Store offset error: {}", err),
            KafkaError::Subscription(err) => write!(f, "Subscription error: {}", err),
            KafkaError::Transaction(err) => write!(f, "Transaction error: {}", err),
            KafkaError::MockCluster(err) => write!(f, "Mock cluster error: {}", err),
        }
    }
}

impl Error for KafkaError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            KafkaError::InvalidResponse { error, .. } => error
                .as_deref()
                .map(|error| error as &(dyn Error + 'static)),
            KafkaError::BrokerReply { error, .. } => error.source(),
            KafkaError::AdminOp(_) => None,
            KafkaError::AdminOpCreation(_) => None,
            KafkaError::Canceled => None,
            KafkaError::ClientConfig(..) => None,
            KafkaError::ClientCreation(_) => None,
            KafkaError::ConsumerCommit(err) => Some(err),
            KafkaError::ConsumerQueueClose(err) => Some(err),
            KafkaError::Flush(err) => Some(err),
            KafkaError::Global(err) => Some(err),
            KafkaError::GroupListFetch(err) => Some(err),
            KafkaError::MessageConsumption(err) => Some(err),
            KafkaError::MessageConsumptionFatal(err) => Some(err),
            KafkaError::MessageProduction(err) => Some(err),
            KafkaError::MetadataFetch(err) => Some(err),
            KafkaError::ProduceLimit { .. } | KafkaError::ProduceQueueFull { .. } => None,
            KafkaError::ResponseFrame(_) => Some(&RDKafkaErrorCode::BadMessage),
            KafkaError::MetadataLimit { .. } => Some(&RDKafkaErrorCode::MetadataLimit),
            KafkaError::NoMessageReceived => None,
            KafkaError::Nul(_) => None,
            KafkaError::OffsetFetch(err) => Some(err),
            KafkaError::PartitionEOF(_) => None,
            KafkaError::PauseResume(_) => None,
            KafkaError::Rebalance(err) => Some(err),
            KafkaError::Seek(_) => None,
            KafkaError::SeekPartitions(err) => Some(err),
            KafkaError::SetPartitionOffset(err) => Some(err),
            KafkaError::StoreOffset(err) => Some(err),
            KafkaError::Subscription(_) => None,
            KafkaError::Transaction(err) => Some(err),
            KafkaError::MockCluster(err) => Some(err),
        }
    }
}

impl From<ffi::NulError> for KafkaError {
    fn from(err: ffi::NulError) -> KafkaError {
        KafkaError::Nul(err)
    }
}

impl KafkaError {
    /// Returns the [`RDKafkaErrorCode`] underlying this error, if any.
    #[allow(clippy::match_same_arms)]
    pub fn rdkafka_error_code(&self) -> Option<RDKafkaErrorCode> {
        match self {
            KafkaError::InvalidResponse { error, .. } => {
                error.as_deref().and_then(Self::rdkafka_error_code)
            }
            KafkaError::BrokerReply { error, .. } => error.rdkafka_error_code(),
            KafkaError::AdminOp(err) => Some(*err),
            KafkaError::AdminOpCreation(_) => None,
            KafkaError::Canceled => None,
            KafkaError::ClientConfig(..) => None,
            KafkaError::ClientCreation(_) => None,
            KafkaError::ConsumerCommit(err) => Some(*err),
            KafkaError::ConsumerQueueClose(err) => Some(*err),
            KafkaError::Flush(err) => Some(*err),
            KafkaError::Global(err) => Some(*err),
            KafkaError::GroupListFetch(err) => Some(*err),
            KafkaError::MessageConsumption(err) => Some(*err),
            KafkaError::MessageConsumptionFatal(err) => Some(*err),
            KafkaError::MessageProduction(err) => Some(*err),
            KafkaError::MetadataFetch(err) => Some(*err),
            KafkaError::ProduceQueueFull { .. } => Some(RDKafkaErrorCode::QueueFull),
            KafkaError::ProduceLimit { .. } => Some(RDKafkaErrorCode::MessageSizeTooLarge),
            KafkaError::ResponseFrame(_) => Some(RDKafkaErrorCode::BadMessage),
            KafkaError::MetadataLimit { .. } => Some(RDKafkaErrorCode::MetadataLimit),
            KafkaError::NoMessageReceived => None,
            KafkaError::Nul(_) => None,
            KafkaError::OffsetFetch(err) => Some(*err),
            KafkaError::PartitionEOF(_) => None,
            KafkaError::PauseResume(_) => None,
            KafkaError::Rebalance(err) => Some(*err),
            KafkaError::Seek(_) => None,
            KafkaError::SeekPartitions(err) => Some(err.code()),
            KafkaError::SetPartitionOffset(err) => Some(*err),
            KafkaError::StoreOffset(err) => Some(*err),
            KafkaError::Subscription(_) => None,
            KafkaError::Transaction(err) => Some(err.code()),
            KafkaError::MockCluster(err) => Some(*err),
        }
    }
}

impl KafkaError {
    /// Returns the selected reply, distinguishing absence from malformed text.
    pub fn broker_reply(&self) -> KafkaResult<Option<&BrokerReply>> {
        match self {
            Self::InvalidResponse { .. } => Err(self.clone()),
            Self::BrokerReply { reply, .. } => Ok(Some(reply)),
            Self::Transaction(error) => error.broker_reply(),
            _ => Ok(None),
        }
    }
    fn with_projection_refusal(self, error: Self) -> Self {
        match error {
            Self::InvalidResponse { part, .. } => Self::InvalidResponse {
                part,
                error: Some(Box::new(self)),
            },
            _ => unreachable!("BrokerReply decoding returns only InvalidResponse"),
        }
    }
    pub(crate) unsafe fn with_error_event(self, event: *mut rdsys::rd_kafka_event_t) -> Self {
        if let Some(frame) = rdsys::rd_kafka_event_response_frame(event).as_ref() {
            return Self::ResponseFrame(Box::new(ResponseFrame {
                detail: CStr::from_ptr(rdsys::rd_kafka_event_error_string(event))
                    .to_string_lossy()
                    .into_owned(),
                size: frame.size as u32,
                maximum: frame.maximum as u32,
                correlation_id: frame.correlation_id,
                peer: CStr::from_ptr(frame.peer).to_string_lossy().into_owned(),
                broker_id: (frame.broker_id >= 0).then_some(frame.broker_id),
                api: (frame.api_key >= 0).then_some((frame.api_key, frame.api_version)),
            }));
        }
        if self.rdkafka_error_code() == Some(RDKafkaErrorCode::MetadataLimit) {
            let mut maximum = 0;
            let observed = rdsys::rd_kafka_event_metadata_items(event, &mut maximum);
            if observed != 0 {
                let detail = CStr::from_ptr(rdsys::rd_kafka_event_error_string(event))
                    .to_string_lossy()
                    .into_owned();
                return Self::MetadataLimit {
                    detail,
                    maximum,
                    observed,
                };
            }
        }
        self.with_reply(rdsys::rd_kafka_event_broker_reply(event))
    }

    pub(crate) fn with_native_error(self, native: &RDKafkaError) -> Self {
        if native.code() == RDKafkaErrorCode::MetadataLimit {
            let mut maximum = 0;
            let observed =
                unsafe { rdsys::rd_kafka_error_metadata_items(native.ptr(), &mut maximum) };
            if observed != 0 {
                return Self::MetadataLimit {
                    detail: native.string(),
                    maximum,
                    observed,
                };
            }
        }
        match native.broker_reply() {
            Ok(Some(reply)) => Self::BrokerReply {
                error: Box::new(self),
                reply: reply.clone(),
            },
            Ok(None) => self,
            Err(error) => self.with_projection_refusal(error),
        }
    }
    pub(crate) unsafe fn with_reply(self, reply: *const rdsys::rd_kafka_broker_reply_t) -> Self {
        match BrokerReply::from_ptr(reply) {
            Ok(Some(reply)) => Self::BrokerReply {
                error: Box::new(self),
                reply,
            },
            Ok(None) => self,
            Err(error) => self.with_projection_refusal(error),
        }
    }
}

#[cfg(test)]
mod response_text_tests {
    use super::*;
    fn reply(name: &[u8], explanation: &[u8], peer: &CStr) -> rdsys::rd_kafka_broker_reply_t {
        let mut raw: rdsys::rd_kafka_broker_reply_t = unsafe { std::mem::zeroed() };
        raw.target = rdsys::rd_kafka_reply_target_t::RD_KAFKA_REPLY_PARTITION;
        raw.api_key = 0;
        raw.api_version = 8;
        raw.broker_id = 7;
        raw.peer = peer.as_ptr();
        raw.name = name.as_ptr().cast();
        raw.name_size = name.len();
        raw.partition = 0;
        raw.code = 29;
        raw.explanation = explanation.as_ptr().cast();
        raw.explanation_size = explanation.len();
        raw
    }
    fn part(error: &KafkaError) -> &'static str {
        match error {
            KafkaError::InvalidResponse { part, .. } => part,
            _ => panic!("{error:?}"),
        }
    }
    #[test]
    fn selected_reply_text_is_fallible_and_keeps_native_ownership() {
        assert!(unsafe { BrokerReply::from_ptr(ptr::null()) }
            .unwrap()
            .is_none());
        let peer = std::ffi::CString::new("broker:9092").unwrap();
        let name = b"t\0inside".to_vec();
        let explanation = b" \0 reason \n".to_vec();
        let valid = reply(&name, &explanation, &peer);
        let decoded = unsafe { BrokerReply::from_ptr(&valid) }.unwrap().unwrap();
        assert_eq!(
            decoded.target,
            ReplyTarget::Partition {
                topic: "t\0inside".into(),
                partition: 0
            }
        );
        assert_eq!(decoded.explanation.as_deref(), Some(" \0 reason \n"));
        for field in ["reply.name", "reply.explanation", "reply.peer"] {
            let bad_peer = std::ffi::CString::new(vec![255]).unwrap();
            let malformed = match field {
                "reply.name" => reply(&[255], &explanation, &peer),
                "reply.explanation" => reply(&name, &[255], &peer),
                _ => reply(&name, &explanation, &bad_peer),
            };
            let error = unsafe { BrokerReply::from_ptr(&malformed) }.unwrap_err();
            assert_eq!(part(&error), field);
            assert_eq!(error.rdkafka_error_code(), None);
            assert!(error.broker_reply().is_err());
            assert!(format!("{error:?}").contains(field));
            assert!(!format!("{error}").contains('\u{fffd}'));
            let original =
                KafkaError::MessageProduction(RDKafkaErrorCode::TopicAuthorizationFailed);
            let old = unsafe { original.clone().with_reply(&valid) };
            let carried = unsafe { old.with_reply(&malformed) };
            assert_eq!(part(&carried), field);
            assert!(carried.broker_reply().is_err());
            assert!(carried.source().is_some());
            assert_eq!(carried.rdkafka_error_code(), original.rdkafka_error_code());
            let native = unsafe {
                RDKafkaError::from_result(
                    RDKafkaRespErr::RD_KAFKA_RESP_ERR_TOPIC_AUTHORIZATION_FAILED,
                    b"native diagnostic\0".as_ptr().cast(),
                    &malformed,
                )
            };
            let copy = native.clone();
            drop(native);
            let wrapped = original.clone().with_native_error(&copy);
            assert_eq!(part(&wrapped), field);
            assert_eq!(wrapped.rdkafka_error_code(), original.rdkafka_error_code());
            assert!(copy.broker_reply().is_err());
            let transaction = KafkaError::Transaction(copy);
            assert_eq!(part(&transaction.broker_reply().unwrap_err()), field);
            assert_eq!(
                transaction.rdkafka_error_code(),
                original.rdkafka_error_code()
            );
        }
        drop((name, explanation, peer));
        assert_eq!(decoded.peer, "broker:9092");
        assert_eq!(decoded.explanation.as_deref(), Some(" \0 reason \n"));
    }
}
