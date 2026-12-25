//! Cluster metadata.

use std::ffi::CStr;
use std::fmt;
use std::slice;

use rdkafka_sys as rdsys;
use rdkafka_sys::types::*;

use crate::error::IsError;
use crate::util::{KafkaDrop, NativePtr};

/// Broker metadata information.
pub struct MetadataBroker(RDKafkaMetadataBroker);

impl MetadataBroker {
    /// Returns `host` without panicking on invalid UTF-8 from the broker.
    pub fn try_host(&self) -> Result<&str, std::str::Utf8Error> {
        unsafe { CStr::from_ptr(self.0.host).to_str() }
    }

    /// Returns the id of the broker.
    pub fn id(&self) -> i32 {
        self.0.id
    }

    /// Returns the host name of the broker.
    pub fn host(&self) -> &str {
        unsafe {
            CStr::from_ptr(self.0.host)
                .to_str()
                .expect("Broker host is not a valid UTF-8 string")
        }
    }

    /// Returns the port of the broker.
    pub fn port(&self) -> i32 {
        self.0.port
    }
}

impl fmt::Debug for MetadataBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetadataBroker")
            .field("id", &self.id())
            .field("host", &self.host())
            .field("port", &self.port())
            .finish()
    }
}

/// Partition metadata information.
pub struct MetadataPartition(RDKafkaMetadataPartition);

impl MetadataPartition {
    /// Returns the id of the partition.
    pub fn id(&self) -> i32 {
        self.0.id
    }

    /// Returns the broker id of the leader broker for the partition.
    pub fn leader(&self) -> i32 {
        self.0.leader
    }

    // TODO: return result?
    /// Returns the metadata error for the partition, or `None` if there is no
    /// error.
    pub fn error(&self) -> Option<RDKafkaRespErr> {
        if self.0.err.is_error() {
            Some(self.0.err)
        } else {
            None
        }
    }

    /// Returns the broker IDs of the replicas.
    pub fn replicas(&self) -> &[i32] {
        unsafe { slice::from_raw_parts(self.0.replicas, self.0.replica_cnt as usize) }
    }

    /// Returns the broker IDs of the in-sync replicas.
    pub fn isr(&self) -> &[i32] {
        unsafe { slice::from_raw_parts(self.0.isrs, self.0.isr_cnt as usize) }
    }
}

impl fmt::Debug for MetadataPartition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug_struct = f.debug_struct("MetadataPartition");
        debug_struct.field("id", &self.id());
        if let Some(err) = self.error() {
            debug_struct.field("error", &err);
        }
        debug_struct
            .field("leader", &self.leader())
            .field("replicas", &self.replicas())
            .field("isr", &self.isr()) // In-Sync Replicas
            .finish()
    }
}

/// Topic metadata information.
pub struct MetadataTopic(RDKafkaMetadataTopic);

impl MetadataTopic {
    /// Returns `name` without panicking on invalid UTF-8 from the broker, or
    /// `None` if the broker sent the topic without a name.
    pub fn try_name(&self) -> Result<Option<&str>, std::str::Utf8Error> {
        if self.0.topic.is_null() {
            return Ok(None);
        }
        unsafe { CStr::from_ptr(self.0.topic).to_str().map(Some) }
    }

    /// Returns the name of the topic.
    pub fn name(&self) -> &str {
        self.try_name()
            .expect("Topic name is not a valid UTF-8 string")
            .expect("Topic has no name")
    }

    /// Returns the partition metadata information for all the partitions.
    pub fn partitions(&self) -> &[MetadataPartition] {
        unsafe {
            slice::from_raw_parts(
                self.0.partitions as *const MetadataPartition,
                self.0.partition_cnt as usize,
            )
        }
    }

    /// Returns the metadata error for the topic, or `None` if there was no
    /// error.
    pub fn error(&self) -> Option<RDKafkaRespErr> {
        if self.0.err.is_error() {
            Some(self.0.err)
        } else {
            None
        }
    }
}

impl fmt::Debug for MetadataTopic {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug_struct = f.debug_struct("MetadataTopic");
        debug_struct.field("name", &self.name());
        if let Some(err) = self.error() {
            debug_struct.field("error", &err);
        }
        debug_struct.field("partitions", &self.partitions());
        debug_struct.finish()
    }
}

/// Metadata container.
///
/// This structure wraps the metadata pointer returned by rdkafka-sys, and
/// deallocates all the native resources when dropped.
pub struct Metadata(NativePtr<RDKafkaMetadata>);

unsafe impl KafkaDrop for RDKafkaMetadata {
    const TYPE: &'static str = "metadata";
    const DROP: unsafe extern "C" fn(*mut Self) = drop_metadata;
}

unsafe extern "C" fn drop_metadata(ptr: *mut RDKafkaMetadata) {
    rdsys::rd_kafka_metadata_destroy(ptr as *const _)
}

impl Metadata {
    /// Returns `orig_broker_name` without panicking on invalid UTF-8 from the broker.
    pub fn try_orig_broker_name(&self) -> Result<&str, std::str::Utf8Error> {
        unsafe { CStr::from_ptr(self.0.orig_broker_name).to_str() }
    }

    /// Creates a new Metadata container given a pointer to the native rdkafka-sys metadata.
    pub(crate) unsafe fn from_ptr(ptr: *const RDKafkaMetadata) -> Metadata {
        Metadata(NativePtr::from_ptr(ptr as *mut _).unwrap())
    }

    /// Returns the ID of the broker originating this metadata.
    pub fn orig_broker_id(&self) -> i32 {
        self.0.orig_broker_id
    }

    /// Returns the hostname of the broker originating this metadata.
    pub fn orig_broker_name(&self) -> &str {
        unsafe {
            CStr::from_ptr(self.0.orig_broker_name)
                .to_str()
                .expect("Broker name is not a valid UTF-8 string")
        }
    }

    /// Returns the metadata information for all the brokers in the cluster.
    pub fn brokers(&self) -> &[MetadataBroker] {
        unsafe {
            slice::from_raw_parts(
                self.0.brokers as *const MetadataBroker,
                self.0.broker_cnt as usize,
            )
        }
    }

    /// Returns the decoded result for a request, topic or partition, refusing invalid UTF-8.
    pub fn broker_reply(
        &self,
        topic: Option<&str>,
        partition: i32,
    ) -> crate::error::KafkaResult<Option<crate::error::BrokerReply>> {
        let topic = match topic.map(std::ffi::CString::new).transpose() {
            Ok(topic) => topic,
            Err(_) => return Ok(None), // Preserve the existing lookup convention for NUL.
        };
        unsafe {
            crate::error::BrokerReply::from_ptr(rdsys::rd_kafka_metadata_broker_reply(
                self.0.ptr(),
                topic.as_ref().map_or(std::ptr::null(), |t| t.as_ptr()),
                partition,
            ))
        }
    }

    /// Returns the metadata information for all the topics in the cluster.
    pub fn topics(&self) -> &[MetadataTopic] {
        unsafe {
            slice::from_raw_parts(
                self.0.topics as *const MetadataTopic,
                self.0.topic_cnt as usize,
            )
        }
    }
}

impl fmt::Debug for Metadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Metadata")
            .field("orig_broker_name", &self.orig_broker_name())
            .field("orig_broker_id", &self.orig_broker_id())
            .field("brokers", &self.brokers())
            .field("topics", &self.topics())
            .finish()
    }
}

unsafe impl Send for Metadata {}
unsafe impl Sync for Metadata {}

#[cfg(test)]
mod response_text_tests {
    use super::*;
    #[test]
    fn broker_topic_and_origin_text_are_fallible() {
        for bytes in [b"valid\0".as_slice(), b"\0", b"\xff\0", b"a\0b\0"] {
            let text = CStr::from_bytes_until_nul(bytes).unwrap();
            let expected = text.to_str();
            let mut broker: RDKafkaMetadataBroker = unsafe { std::mem::zeroed() };
            broker.host = text.as_ptr() as *mut _;
            assert_eq!(MetadataBroker(broker).try_host(), expected);
            let mut topic: RDKafkaMetadataTopic = unsafe { std::mem::zeroed() };
            topic.topic = text.as_ptr() as *mut _;
            assert_eq!(MetadataTopic(topic).try_name(), expected.map(Some));
            let mut metadata: RDKafkaMetadata = unsafe { std::mem::zeroed() };
            metadata.orig_broker_name = text.as_ptr() as *mut _;
            // This borrowed test struct is Rust-owned, not allocated by the C API.
            let metadata = std::mem::ManuallyDrop::new(unsafe { Metadata::from_ptr(&metadata) });
            assert_eq!(metadata.try_orig_broker_name(), expected);
        }
    }

    #[test]
    fn a_topic_without_a_name_reads_as_none() {
        let topic: RDKafkaMetadataTopic = unsafe { std::mem::zeroed() };
        assert_eq!(MetadataTopic(topic).try_name(), Ok(None));
    }
}
