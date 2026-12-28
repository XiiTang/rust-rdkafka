//! Low-level Kafka producers.
//!
//! For more information about the producers provided in rdkafka, refer to the
//! [`producer`](super) module documentation.
//!
//! ## `BaseProducer`
//!
//! The [`BaseProducer`] is a low level Kafka producer designed to be as similar
//! as possible to the underlying C librdkafka producer, while maintaining a
//! safe Rust interface.
//!
//! Production of messages is fully asynchronous. The librdkafka producer will
//! take care of buffering requests together according to configuration, and to
//! send them efficiently. Once a message has been produced, or the retry count
//! reached, a callback function called delivery callback will be called.
//!
//! The `BaseProducer` requires a [`ProducerContext`] which will be used to
//! specify the delivery callback and the
//! [`DeliveryOpaque`](ProducerContext::DeliveryOpaque). The `DeliveryOpaque` is
//! a user-defined type that the user can pass to the `send` method of the
//! producer, and that the producer will then forward to the delivery callback
//! of the corresponding message. The `DeliveryOpaque` is useful in case the
//! delivery callback requires additional information about the message (such as
//! message id for example).
//!
//! ### Calling poll
//!
//! To execute delivery callbacks the `poll` method of the producer should be
//! called regularly. If `poll` is not called, or not often enough, a
//! [`RDKafkaErrorCode::QueueFull`] error will be returned.
//!
//! ## `ThreadedProducer`
//!
//! The `ThreadedProducer` is a wrapper around the `BaseProducer` which spawns a
//! thread dedicated to calling `poll` on the producer at regular intervals, so
//! that the user doesn't have to. The thread is started when the producer is
//! created, and it will be terminated once the producer goes out of scope.
//!
//! A [`RDKafkaErrorCode::QueueFull`] error can still be returned in case the
//! polling thread is not fast enough or Kafka is not able to receive data and
//! acknowledge messages quickly enough. If this error is returned, the caller
//! should wait and try again.

use std::collections::HashMap;
use std::ffi::{CStr, CString};
use std::fmt;
use std::marker::PhantomData;
use std::mem;
use std::os::raw::c_void;
use std::ptr;
use std::slice;
use std::str;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use rdkafka_sys as rdsys;
use rdkafka_sys::rd_kafka_vtype_t::*;
use rdkafka_sys::types::*;

use crate::admin::NativeEvent;
use crate::client::{Client, EventPollResult, NativeQueue, NonemptyCallback};
use crate::config::{ClientConfig, FromClientConfig, FromClientConfigAndContext};
use crate::consumer::ConsumerGroupMetadata;
use crate::error::{IsError, KafkaError, KafkaResult, RDKafkaError};
use crate::log::{trace, warn};
use crate::message::{BorrowedMessage, OwnedHeaders, ToBytes};
use crate::producer::{
    DefaultProducerContext, Partitioner, Producer, ProducerContext, PurgeConfig,
};
use crate::topic_partition_list::TopicPartitionList;
use crate::util::{Deadline, IntoOpaque, Timeout};

pub use crate::message::DeliveryResult;

use super::NoCustomPartitioner;

//
// ********** BASE PRODUCER **********
//

/// A record for the [`BaseProducer`] and [`ThreadedProducer`].
///
/// The `BaseRecord` is a structure that can be used to provide a new record to
/// [`BaseProducer::send`] or [`ThreadedProducer::send`]. Since most fields are
/// optional, a `BaseRecord` can be constructed using the builder pattern.
///
/// # Examples
///
/// This example will create a `BaseRecord` with no
/// [`DeliveryOpaque`](ProducerContext::DeliveryOpaque):
///
/// ```rust,no_run
/// # use rdkafka::producer::BaseRecord;
/// # use rdkafka::message::ToBytes;
/// let record = BaseRecord::to("topic_name")  // destination topic
///     .key(&[1, 2, 3, 4])                    // message key
///     .payload("content")                    // message payload
///     .partition(5);                         // target partition
/// ```
///
/// The following example will build a similar record, but it will use a number
/// as the `DeliveryOpaque` for the message:
///
/// ```rust,no_run
/// # use rdkafka::producer::BaseRecord;
/// # use rdkafka::message::ToBytes;
/// let record = BaseRecord::with_opaque_to("topic_name", 123) // destination topic and message id
///     .key(&[1, 2, 3, 4])                                    // message key
///     .payload("content")                                    // message payload
///     .partition(5);                                         // target partition
/// ```
#[derive(Debug)]
pub struct BaseRecord<'a, K: ToBytes + ?Sized = (), P: ToBytes + ?Sized = (), D: IntoOpaque = ()> {
    /// Required destination topic.
    pub topic: &'a str,
    /// Optional destination partition.
    pub partition: Option<i32>,
    /// Optional payload.
    pub payload: Option<&'a P>,
    /// Optional key.
    pub key: Option<&'a K>,
    /// Optional timestamp.
    ///
    /// Note that Kafka represents timestamps as the number of milliseconds
    /// since the Unix epoch.
    pub timestamp: Option<i64>,
    /// Optional message headers.
    pub headers: Option<OwnedHeaders>,
    /// Required delivery opaque (defaults to `()` if not required).
    pub delivery_opaque: D,
}

impl<'a, K: ToBytes + ?Sized, P: ToBytes + ?Sized, D: IntoOpaque> BaseRecord<'a, K, P, D> {
    /// Creates a new record with the specified topic name and delivery opaque.
    pub fn with_opaque_to(topic: &'a str, delivery_opaque: D) -> BaseRecord<'a, K, P, D> {
        BaseRecord {
            topic,
            partition: None,
            payload: None,
            key: None,
            timestamp: None,
            headers: None,
            delivery_opaque,
        }
    }

    /// Sets the destination partition of the record.
    pub fn partition(mut self, partition: i32) -> BaseRecord<'a, K, P, D> {
        self.partition = Some(partition);
        self
    }

    /// Sets the payload of the record.
    pub fn payload(mut self, payload: &'a P) -> BaseRecord<'a, K, P, D> {
        self.payload = Some(payload);
        self
    }

    /// Sets the key of the record.
    pub fn key(mut self, key: &'a K) -> BaseRecord<'a, K, P, D> {
        self.key = Some(key);
        self
    }

    /// Sets the timestamp of the record.
    ///
    /// Note that Kafka represents timestamps as the number of milliseconds
    /// since the Unix epoch.
    pub fn timestamp(mut self, timestamp: i64) -> BaseRecord<'a, K, P, D> {
        self.timestamp = Some(timestamp);
        self
    }

    /// Sets the headers of the record.
    pub fn headers(mut self, headers: OwnedHeaders) -> BaseRecord<'a, K, P, D> {
        self.headers = Some(headers);
        self
    }

    /// Sets the destination topic of the record.
    pub fn topic(mut self, topic: &'a str) -> BaseRecord<'a, K, P, D> {
        self.topic = topic;
        self
    }

    /// Sets the delivery opaque of the record.
    pub fn delivery_opaque(mut self, delivery_opaque: D) -> BaseRecord<'a, K, P, D> {
        self.delivery_opaque = delivery_opaque;
        self
    }
}

impl<'a, K: ToBytes + ?Sized, P: ToBytes + ?Sized> BaseRecord<'a, K, P, ()> {
    /// Creates a new record with the specified topic name.
    pub fn to(topic: &'a str) -> BaseRecord<'a, K, P, ()> {
        BaseRecord {
            topic,
            partition: None,
            payload: None,
            key: None,
            timestamp: None,
            headers: None,
            delivery_opaque: (),
        }
    }
}

unsafe extern "C" fn partitioner_cb<Part: Partitioner, C: ProducerContext<Part>>(
    topic: *const RDKafkaTopic,
    keydata: *const c_void,
    keylen: usize,
    partition_cnt: i32,
    rkt_opaque: *mut c_void,
    _msg_opaque: *mut c_void,
) -> i32 {
    let topic_name = CStr::from_ptr(rdsys::rd_kafka_topic_name(topic));
    let topic_name = str::from_utf8_unchecked(topic_name.to_bytes());

    let is_partition_available = |p: i32| rdsys::rd_kafka_topic_partition_available(topic, p) == 1;

    let key = if keydata.is_null() {
        None
    } else {
        Some(slice::from_raw_parts(keydata as *const u8, keylen))
    };

    let producer_context = &mut *(rkt_opaque as *mut C);

    producer_context
        .get_custom_partitioner()
        .expect("custom partitioner is not set")
        .partition(topic_name, key, partition_cnt, is_partition_available)
}

impl FromClientConfig for BaseProducer<DefaultProducerContext> {
    /// Creates a new `BaseProducer` starting from a configuration.
    fn from_config(config: &ClientConfig) -> KafkaResult<BaseProducer<DefaultProducerContext>> {
        BaseProducer::from_config_and_context(config, DefaultProducerContext)
    }
}

impl<C, Part> FromClientConfigAndContext<C> for BaseProducer<C, Part>
where
    Part: Partitioner,
    C: ProducerContext<Part>,
{
    /// Creates a new `BaseProducer` starting from a configuration and a
    /// context.
    ///
    /// SAFETY: Raw pointer to custom partitioner is used as opaque.
    /// It's comes from reference to field in producer context so it's valid as the context is valid.
    fn from_config_and_context(
        config: &ClientConfig,
        context: C,
    ) -> KafkaResult<BaseProducer<C, Part>> {
        let native_config = config.create_native_config()?;
        let context = Arc::new(context);

        if context.get_custom_partitioner().is_some() {
            let default_topic_config =
                unsafe { rdsys::rd_kafka_conf_get_default_topic_conf(native_config.ptr()) };
            unsafe {
                rdsys::rd_kafka_topic_conf_set_opaque(
                    default_topic_config,
                    Arc::as_ptr(&context) as *mut c_void,
                )
            };
            unsafe {
                rdsys::rd_kafka_topic_conf_set_partitioner_cb(
                    default_topic_config,
                    Some(partitioner_cb::<Part, C>),
                )
            }
        }

        unsafe {
            rdsys::rd_kafka_conf_set_events(
                native_config.ptr(),
                rdsys::RD_KAFKA_EVENT_DR
                    | rdsys::RD_KAFKA_EVENT_STATS
                    | rdsys::RD_KAFKA_EVENT_ERROR,
            )
        };
        let client = Client::new_context_arc(
            config,
            native_config,
            RDKafkaType::RD_KAFKA_PRODUCER,
            context,
        )?;
        Ok(BaseProducer::from_client(client))
    }
}

/// Lowest level Kafka producer.
///
/// The `BaseProducer` needs to be polled at regular intervals in order to serve
/// queued delivery report callbacks (for more information, refer to the
/// module-level documentation).
///
/// # Example usage
///
/// This code will send a message to Kafka. No custom [`ProducerContext`] is
/// specified, so the [`DefaultProducerContext`] will be used. To see how to use
/// a producer context, refer to the examples in the [`examples`] folder.
///
/// ```rust
/// use rdkafka::config::ClientConfig;
/// use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
/// use std::time::Duration;
///
/// let producer: BaseProducer = ClientConfig::new()
///     .set("bootstrap.servers", "kafka:9092")
///     .create()
///     .expect("Producer creation error");
///
/// producer.send(
///     BaseRecord::to("destination_topic")
///         .payload("this is the payload")
///         .key("and this is a key"),
/// ).expect("Failed to enqueue");
///
/// // Poll at regular intervals to process all the asynchronous delivery events.
/// for _ in 0..10 {
///     producer.poll(Duration::from_millis(100));
/// }
///
/// // And/or flush the producer before dropping it.
/// producer.flush(Duration::from_secs(1));
/// ```
///
/// [`examples`]: https://github.com/fede1024/rust-rdkafka/blob/master/examples/
///
pub struct BaseProducer<C = DefaultProducerContext, Part = NoCustomPartitioner>
where
    Part: Partitioner,
    C: ProducerContext<Part>,
{
    client: Client<C>,
    queue: NativeQueue,
    _partitioner: PhantomData<Part>,
    // Dropped after `client` and `queue`, once librdkafka is destroyed.
    outstanding: Outstanding<<C as ProducerContext<Part>>::DeliveryOpaque>,
    nonempty_callback: Option<NonemptyCallback>,
    #[cfg(test)]
    leave_reports_unread: AtomicBool,
    #[cfg(feature = "native-test-adapter")]
    event_hook: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

/// The delivery opaques librdkafka holds. Each is taken back exactly once: by
/// its delivery report, by its refused send, or, for one whose report was
/// never read, when this set is dropped after native destruction, which
/// destroys unread reports without returning their opaques. Every opaque is
/// tracked: `IntoOpaque::into_ptr` may allocate whatever the type holds, so a
/// type without drop glue can still own memory that only `from_ptr` frees.
struct Outstanding<D: IntoOpaque> {
    pointers: Mutex<HashMap<usize, usize>>,
    _opaque: PhantomData<D>,
}

impl<D: IntoOpaque> Outstanding<D> {
    fn new() -> Self {
        Outstanding {
            pointers: Mutex::new(HashMap::new()),
            _opaque: PhantomData,
        }
    }

    fn pointers(&self) -> MutexGuard<'_, HashMap<usize, usize>> {
        self.pointers.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records an opaque about to be handed to librdkafka.
    fn insert(&self, ptr: *mut c_void) {
        *self.pointers().entry(ptr as usize).or_default() += 1;
    }

    /// Takes back an opaque librdkafka returned.
    ///
    /// # Safety
    ///
    /// `ptr` must be an opaque recorded by `insert` and returned once.
    unsafe fn take(&self, ptr: *mut c_void) -> D {
        {
            let mut pointers = self.pointers();
            if let Some(count) = pointers.get_mut(&(ptr as usize)) {
                *count -= 1;
                if *count == 0 {
                    pointers.remove(&(ptr as usize));
                }
            }
        }
        unsafe { D::from_ptr(ptr) }
    }
}

impl<D: IntoOpaque> Drop for Outstanding<D> {
    fn drop(&mut self) {
        let pointers = self
            .pointers
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        for (ptr, count) in pointers.drain() {
            for _ in 0..count {
                // SAFETY: librdkafka is destroyed, so no report can return it.
                drop(unsafe { D::from_ptr(ptr as *mut c_void) });
            }
        }
    }
}

impl<C, Part> fmt::Debug for BaseProducer<C, Part>
where
    Part: Partitioner,
    C: ProducerContext<Part>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BaseProducer")
            .field("native_ptr", &self.native_ptr())
            .field("queue", &self.queue)
            .finish()
    }
}

impl<C, Part> BaseProducer<C, Part>
where
    Part: Partitioner,
    C: ProducerContext<Part>,
{
    /// Creates a base producer starting from a Client.
    fn from_client(client: Client<C>) -> BaseProducer<C, Part> {
        let queue = client.main_queue();
        BaseProducer {
            client,
            queue,
            _partitioner: PhantomData,
            outstanding: Outstanding::new(),
            nonempty_callback: None,
            #[cfg(test)]
            leave_reports_unread: AtomicBool::new(false),
            #[cfg(feature = "native-test-adapter")]
            event_hook: Mutex::new(None),
        }
    }

    /// Polls the producer
    ///
    /// Regular calls to `poll` are required to process the events and execute
    /// the message delivery callbacks.
    pub fn poll<T: Into<Timeout>>(&self, timeout: T) {
        let deadline: Deadline = timeout.into().into();
        loop {
            let event = self.client().poll_event(&self.queue, &deadline);
            if let EventPollResult::Event(ev) = event {
                let evtype = unsafe { rdsys::rd_kafka_event_type(ev.ptr()) };
                match evtype {
                    rdsys::RD_KAFKA_EVENT_DR => self.handle_delivery_report_event(ev),
                    // Already passed to `ClientContext::error` by `Client::poll_event`.
                    rdsys::RD_KAFKA_EVENT_ERROR => {}
                    _ => {
                        let evname = unsafe {
                            let evname = rdsys::rd_kafka_event_name(ev.ptr());
                            CStr::from_ptr(evname).to_string_lossy()
                        };
                        warn!("Ignored event '{}' on base producer poll", evname);
                    }
                }
            }
            if deadline.elapsed() {
                break;
            }
        }
    }

    /// Number of events waiting for [`Self::poll`].
    pub fn queued_events(&self) -> usize {
        self.queue.len()
    }

    /// Sets a callback that will be invoked whenever the queue
    /// [`Self::poll`] reads becomes nonempty.
    ///
    /// It is not invoked for events already queued, nor again until the queue
    /// has been emptied: read [`Self::queued_events`] before waiting for it.
    /// It runs on a librdkafka thread that holds the queue's lock, so it must
    /// not call the client, block or panic. Replacing it or dropping the
    /// producer drops it once it can no longer run.
    pub fn set_nonempty_callback<F>(&mut self, f: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        let f: NonemptyCallback = Box::new(Box::new(f));
        // SAFETY: `f` is kept until the next call replaces it or `Drop` clears
        // it.
        unsafe { self.queue.set_nonempty_callback(&f) };
        self.nonempty_callback = Some(f);
    }

    fn handle_delivery_report_event(&self, event: NativeEvent) {
        #[cfg(test)]
        if self.leave_reports_unread.load(Ordering::SeqCst) {
            return;
        }
        let max_messages = unsafe { rdsys::rd_kafka_event_message_count(event.ptr()) };
        let messages: Vec<*const RDKafkaMessage> = Vec::with_capacity(max_messages);

        let mut messages = mem::ManuallyDrop::new(messages);
        let messages = unsafe {
            let msgs_cnt = rdsys::rd_kafka_event_message_array(
                event.ptr(),
                messages.as_mut_ptr(),
                max_messages,
            );
            Vec::from_raw_parts(messages.as_mut_ptr(), msgs_cnt, max_messages)
        };

        let ev = Arc::new(event);
        for msg in messages {
            let delivery_result =
                unsafe { BorrowedMessage::from_dr_event(msg as *mut _, ev.clone(), self.client()) };
            let delivery_opaque = unsafe { self.outstanding.take((*msg)._private) };
            self.context().delivery(&delivery_result, delivery_opaque);
        }
        #[cfg(feature = "native-test-adapter")]
        {
            let hook = self.event_hook.lock().unwrap().clone();
            if let Some(hook) = hook {
                hook();
            }
        }
    }

    /// Test fixture hook after delivery callbacks return, while the actual
    /// delivery event is still alive. Never enabled by release dependencies.
    #[cfg(feature = "native-test-adapter")]
    pub fn set_delivery_event_hook_for_tests(&self, hook: Arc<dyn Fn() + Send + Sync>) {
        *self.event_hook.lock().unwrap() = Some(hook);
    }

    /// Returns a pointer to the native Kafka client.
    fn native_ptr(&self) -> *mut RDKafka {
        self.client.native_ptr()
    }

    /// Sends a message to Kafka.
    ///
    /// Message fields such as key, payload, partition, timestamp etc. are
    /// provided to this method via a [`BaseRecord`]. If the message is
    /// correctly enqueued in the producer's memory buffer, the method will take
    /// ownership of the record and return immediately; in case of failure to
    /// enqueue, the original record is returned, alongside an error code. If
    /// the message fails to be produced after being enqueued in the buffer, the
    /// [`ProducerContext::delivery`] method will be called asynchronously, with
    /// the provided [`ProducerContext::DeliveryOpaque`].
    ///
    /// When no partition is specified the underlying Kafka library picks a
    /// partition based on a hash of the key. If no key is specified, a random
    /// partition will be used. To correctly handle errors, the delivery
    /// callback should be implemented.
    ///
    /// Note that this method will never block.
    // Simplifying the return type requires generic associated types, which are
    // unstable.
    #[allow(clippy::result_large_err)]
    pub fn send<'a, K, P>(
        &self,
        record: BaseRecord<'a, K, P, C::DeliveryOpaque>,
    ) -> Result<(), (KafkaError, BaseRecord<'a, K, P, C::DeliveryOpaque>)>
    where
        K: ToBytes + ?Sized,
        P: ToBytes + ?Sized,
    {
        self.send_with_size(record).map_err(|(error, record)| {
            let error = match error {
                KafkaError::ProduceQueueFull { .. } => {
                    KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull)
                }
                KafkaError::ProduceLimit { .. } => {
                    KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge)
                }
                other => other,
            };
            (error, record)
        })
    }

    /// Like [`BaseProducer::send`], with [`KafkaError::ProduceLimit`] when
    /// librdkafka refuses the estimated record size before queue admission.
    /// A queue refusal returns the snapshot in [`KafkaError::ProduceQueueFull`].
    #[allow(clippy::result_large_err)]
    pub fn send_with_size<'a, K, P>(
        &self,
        mut record: BaseRecord<'a, K, P, C::DeliveryOpaque>,
    ) -> Result<(), (KafkaError, BaseRecord<'a, K, P, C::DeliveryOpaque>)>
    where
        K: ToBytes + ?Sized,
        P: ToBytes + ?Sized,
    {
        fn as_bytes(opt: Option<&(impl ?Sized + ToBytes)>) -> (*mut c_void, usize) {
            match opt.map(ToBytes::to_bytes) {
                None => (ptr::null_mut(), 0),
                Some(p) => (p.as_ptr() as *mut c_void, p.len()),
            }
        }
        let (payload_ptr, payload_len) = as_bytes(record.payload);
        let (key_ptr, key_len) = as_bytes(record.key);
        let topic_cstring = match CString::new(record.topic) {
            Ok(topic) => topic,
            Err(nul_error) => return Err((nul_error.into(), record)),
        };
        let opaque_ptr = record.delivery_opaque.into_ptr();
        self.outstanding.insert(opaque_ptr);
        let mut size = rdsys::rd_kafka_produce_size_t::default();
        let mut queue = rdsys::rd_kafka_produce_queue_t::default();
        let produce_error = unsafe {
            rdsys::rd_kafka_producev(
                self.native_ptr(),
                RD_KAFKA_VTYPE_TOPIC,
                topic_cstring.as_ptr(),
                RD_KAFKA_VTYPE_PARTITION,
                record.partition.unwrap_or(-1),
                RD_KAFKA_VTYPE_MSGFLAGS,
                rdsys::RD_KAFKA_MSG_F_COPY,
                RD_KAFKA_VTYPE_VALUE,
                payload_ptr,
                payload_len,
                RD_KAFKA_VTYPE_KEY,
                key_ptr,
                key_len,
                RD_KAFKA_VTYPE_OPAQUE,
                opaque_ptr,
                if record.timestamp.is_some() {
                    RD_KAFKA_VTYPE_TIMESTAMP_EXACT
                } else {
                    RD_KAFKA_VTYPE_TIMESTAMP
                },
                record.timestamp.unwrap_or(0),
                RD_KAFKA_VTYPE_HEADERS,
                record
                    .headers
                    .as_ref()
                    .map_or(ptr::null_mut(), OwnedHeaders::ptr),
                RD_KAFKA_VTYPE_SIZE_REFUSAL,
                &mut size as *mut rdsys::rd_kafka_produce_size_t,
                RD_KAFKA_VTYPE_QUEUE_REFUSAL,
                &mut queue as *mut rdsys::rd_kafka_produce_queue_t,
                RD_KAFKA_VTYPE_END,
            )
        };
        if produce_error.is_error() {
            record.delivery_opaque = unsafe { self.outstanding.take(opaque_ptr) };
            let error = if size.maximum != 0 {
                KafkaError::ProduceLimit {
                    maximum: size.maximum as u64,
                    observed: size.observed as u64,
                }
            } else if queue.maximum_bytes != 0 {
                KafkaError::ProduceQueueFull {
                    maximum_bytes: queue.maximum_bytes as u64,
                    held_bytes: queue.held_bytes as u64,
                    requested_bytes: queue.requested_bytes as u64,
                    maximum_messages: queue.maximum_messages,
                    held_messages: queue.held_messages,
                }
            } else {
                KafkaError::MessageProduction(produce_error.into())
            };
            Err((error, record))
        } else {
            // The kafka producer now owns the headers
            mem::forget(record.headers);
            Ok(())
        }
    }
}

impl<C, Part> Producer<C, Part> for BaseProducer<C, Part>
where
    Part: Partitioner,
    C: ProducerContext<Part>,
{
    fn client(&self) -> &Client<C> {
        &self.client
    }

    // As this library uses the rdkafka Event API, flush will not call rd_kafka_poll() but instead wait for
    // the librdkafka-handled message count to reach zero. Runs until value reaches zero or timeout.
    // https://github.com/confluentinc/librdkafka/blob/c024ac13daf98667de2b8724986e97f489644c15/src/rdkafka.c#L4542-L4551
    fn flush<T: Into<Timeout>>(&self, timeout: T) -> KafkaResult<()> {
        let deadline: Deadline = timeout.into().into();
        loop {
            match unsafe { rdsys::rd_kafka_flush(self.native_ptr(), 0) } {
                rdsys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR_NO_ERROR => {
                    // Flush completed
                    return Ok(());
                }
                to @ rdsys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__TIMED_OUT => {
                    if deadline.elapsed() {
                        return Err(KafkaError::Flush(to.into()));
                    }
                    self.poll(deadline.remaining().min(Duration::from_millis(100)));
                }
                e => return Err(KafkaError::Flush(e.into())),
            };
        }
    }

    fn purge(&self, flags: PurgeConfig) {
        let ret = unsafe { rdsys::rd_kafka_purge(self.native_ptr(), flags.flag_bits) };
        if ret.is_error() {
            panic!(
                "According to librdkafka's doc, calling this with valid arguments on a producer \
                    can only result in a success, but it still failed: {}",
                RDKafkaErrorCode::from(ret)
            )
        }
    }

    fn in_flight_count(&self) -> i32 {
        unsafe { rdsys::rd_kafka_outq_len(self.native_ptr()) }
    }

    fn init_transactions<T: Into<Timeout>>(&self, timeout: T) -> KafkaResult<()> {
        let ret = unsafe {
            RDKafkaError::from_ptr(rdsys::rd_kafka_init_transactions(
                self.native_ptr(),
                timeout.into().as_millis(),
            ))
        };
        if ret.is_error() {
            Err(KafkaError::Transaction(ret))
        } else {
            Ok(())
        }
    }

    fn begin_transaction(&self) -> KafkaResult<()> {
        let ret =
            unsafe { RDKafkaError::from_ptr(rdsys::rd_kafka_begin_transaction(self.native_ptr())) };
        if ret.is_error() {
            Err(KafkaError::Transaction(ret))
        } else {
            Ok(())
        }
    }

    fn send_offsets_to_transaction<T: Into<Timeout>>(
        &self,
        offsets: &TopicPartitionList,
        cgm: &ConsumerGroupMetadata,
        timeout: T,
    ) -> KafkaResult<()> {
        let ret = unsafe {
            RDKafkaError::from_ptr(rdsys::rd_kafka_send_offsets_to_transaction(
                self.native_ptr(),
                offsets.ptr(),
                cgm.ptr(),
                timeout.into().as_millis(),
            ))
        };
        if ret.is_error() {
            Err(KafkaError::Transaction(ret))
        } else {
            Ok(())
        }
    }

    fn commit_transaction<T: Into<Timeout>>(&self, timeout: T) -> KafkaResult<()> {
        // rd_kafka_commit_transaction will call flush but the user must call poll in order to
        // server the event queue. In order to avoid blocking here forever on the base producer,
        // we call Flush that will flush the outstanding messages and serve the event queue.
        // https://github.com/confluentinc/librdkafka/blob/95a542c87c61d2c45b445f91c73dd5442eb04f3c/src/rdkafka.h#L10231
        // The recommended timeout here is -1 (never, i.e, infinite).
        let timeout = timeout.into();
        self.flush(timeout)?;
        let ret = unsafe {
            RDKafkaError::from_ptr(rdsys::rd_kafka_commit_transaction(
                self.native_ptr(),
                timeout.as_millis(),
            ))
        };
        if ret.is_error() {
            Err(KafkaError::Transaction(ret))
        } else {
            Ok(())
        }
    }

    fn abort_transaction<T: Into<Timeout>>(&self, timeout: T) -> KafkaResult<()> {
        let ret = unsafe {
            RDKafkaError::from_ptr(rdsys::rd_kafka_abort_transaction(
                self.native_ptr(),
                timeout.into().as_millis(),
            ))
        };
        if ret.is_error() {
            Err(KafkaError::Transaction(ret))
        } else {
            Ok(())
        }
    }
}

impl<C, Part: Partitioner> Drop for BaseProducer<C, Part>
where
    C: ProducerContext<Part>,
{
    fn drop(&mut self) {
        self.queue.clear_nonempty_callback();
        self.purge(PurgeConfig::default().queue().inflight());
        // Still have to flush after purging to get the results that have been made ready by the purge
        // Reports still unread are destroyed with the client; their opaques are
        // reclaimed when `outstanding` drops after it.
        if let Err(err) = self.flush(Timeout::After(Duration::from_millis(500))) {
            warn!(
                "Failed to flush outstanding messages while dropping the producer: {:?}",
                err
            );
        }
    }
}

//
// ********** THREADED PRODUCER **********
//

/// A low-level Kafka producer with a separate thread for event handling.
///
/// The `ThreadedProducer` is a [`BaseProducer`] with a separate thread
/// dedicated to calling `poll` at regular intervals in order to execute any
/// queued events, such as delivery notifications. The thread will be
/// automatically stopped when the producer is dropped.
#[must_use = "The threaded producer will stop immediately if unused"]
pub struct ThreadedProducer<C, Part: Partitioner = NoCustomPartitioner>
where
    C: ProducerContext<Part> + 'static,
{
    producer: Arc<BaseProducer<C, Part>>,
    should_stop: Arc<AtomicBool>,
    handle: Option<Arc<JoinHandle<()>>>,
}

impl FromClientConfig for ThreadedProducer<DefaultProducerContext, NoCustomPartitioner> {
    fn from_config(config: &ClientConfig) -> KafkaResult<ThreadedProducer<DefaultProducerContext>> {
        ThreadedProducer::from_config_and_context(config, DefaultProducerContext)
    }
}

impl<C, Part> FromClientConfigAndContext<C> for ThreadedProducer<C, Part>
where
    Part: Partitioner + Send + Sync + 'static,
    C: ProducerContext<Part> + 'static,
{
    fn from_config_and_context(
        config: &ClientConfig,
        context: C,
    ) -> KafkaResult<ThreadedProducer<C, Part>> {
        let producer = Arc::new(BaseProducer::from_config_and_context(config, context)?);
        let should_stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let producer = Arc::clone(&producer);
            let should_stop = should_stop.clone();
            thread::Builder::new()
                .name("producer polling thread".to_string())
                .spawn(move || {
                    trace!("Polling thread loop started");
                    loop {
                        producer.poll(Duration::from_millis(100));
                        if should_stop.load(Ordering::Relaxed) {
                            // We received nothing and the thread should
                            // stop, so break the loop.
                            break;
                        }
                    }
                    trace!("Polling thread loop terminated");
                })
                .expect("Failed to start polling thread")
        };
        Ok(ThreadedProducer {
            producer,
            should_stop,
            handle: Some(Arc::new(thread)),
        })
    }
}

impl<C, Part> ThreadedProducer<C, Part>
where
    Part: Partitioner,
    C: ProducerContext<Part> + 'static,
{
    /// Sends a message to Kafka.
    ///
    /// See the documentation for [`BaseProducer::send`] for details.
    // Simplifying the return type requires generic associated types, which are
    // unstable.
    #[allow(clippy::result_large_err)]
    pub fn send<'a, K, P>(
        &self,
        record: BaseRecord<'a, K, P, C::DeliveryOpaque>,
    ) -> Result<(), (KafkaError, BaseRecord<'a, K, P, C::DeliveryOpaque>)>
    where
        K: ToBytes + ?Sized,
        P: ToBytes + ?Sized,
    {
        self.producer.send(record)
    }

    /// Polls the internal producer.
    ///
    /// This is not normally required since the `ThreadedProducer` has a thread
    /// dedicated to calling `poll` regularly.
    pub fn poll<T: Into<Timeout>>(&self, timeout: T) {
        self.producer.poll(timeout);
    }
}

impl<C, Part> Producer<C, Part> for ThreadedProducer<C, Part>
where
    Part: Partitioner,
    C: ProducerContext<Part> + 'static,
{
    fn client(&self) -> &Client<C> {
        self.producer.client()
    }

    fn flush<T: Into<Timeout>>(&self, timeout: T) -> KafkaResult<()> {
        self.producer.flush(timeout)
    }

    fn purge(&self, flags: PurgeConfig) {
        self.producer.purge(flags)
    }

    fn in_flight_count(&self) -> i32 {
        self.producer.in_flight_count()
    }

    fn init_transactions<T: Into<Timeout>>(&self, timeout: T) -> KafkaResult<()> {
        self.producer.init_transactions(timeout)
    }

    fn begin_transaction(&self) -> KafkaResult<()> {
        self.producer.begin_transaction()
    }

    fn send_offsets_to_transaction<T: Into<Timeout>>(
        &self,
        offsets: &TopicPartitionList,
        cgm: &ConsumerGroupMetadata,
        timeout: T,
    ) -> KafkaResult<()> {
        self.producer
            .send_offsets_to_transaction(offsets, cgm, timeout)
    }

    fn commit_transaction<T: Into<Timeout>>(&self, timeout: T) -> KafkaResult<()> {
        self.producer.commit_transaction(timeout)
    }

    fn abort_transaction<T: Into<Timeout>>(&self, timeout: T) -> KafkaResult<()> {
        self.producer.abort_transaction(timeout)
    }
}

impl<C: ProducerContext + 'static> Clone for ThreadedProducer<C> {
    fn clone(&self) -> Self {
        Self {
            producer: Arc::clone(&self.producer),
            should_stop: Arc::clone(&self.should_stop),
            handle: self.handle.clone(),
        }
    }
}

impl<C, Part> Drop for ThreadedProducer<C, Part>
where
    Part: Partitioner,
    C: ProducerContext<Part> + 'static,
{
    fn drop(&mut self) {
        trace!("Destroy ThreadedProducer");
        if let Some(handle) = self.handle.take().and_then(Arc::into_inner) {
            trace!("Stopping polling");
            self.should_stop.store(true, Ordering::Relaxed);
            trace!("Waiting for polling thread termination");
            match handle.join() {
                Ok(()) => trace!("Polling stopped"),
                Err(e) => warn!("Failure while terminating thread: {:?}", e),
            };
        }
        trace!("ThreadedProducer destroyed");
    }
}

#[cfg(test)]
mod ownership_tests {
    use super::*;
    use crate::{client::ClientContext, mocking::MockCluster};
    use std::sync::atomic::AtomicUsize;
    use std::time::Instant;

    struct Kept {
        native_destroyed: Vec<Arc<AtomicBool>>,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Kept {
        fn drop(&mut self) {
            for probe in &self.native_destroyed {
                assert!(
                    probe.load(Ordering::SeqCst),
                    "client and queue destruction must precede unread reclaim"
                );
            }
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    #[derive(Clone, Default)]
    struct Reports {
        events: Arc<Mutex<Vec<Arc<NativeEvent>>>>,
        count: Arc<AtomicUsize>,
        unwind: bool,
    }
    impl ClientContext for Reports {}
    impl ProducerContext for Reports {
        type DeliveryOpaque = Arc<Kept>;
        fn delivery(&self, result: &DeliveryResult<'_>, opaque: Self::DeliveryOpaque) {
            let message = match result {
                Ok(message) | Err((_, message)) => message,
            };
            let event = message.event_for_tests();
            // The opaque is the callback's to drop; the event holds no Rust
            // owner for it.
            drop(opaque);
            self.count.fetch_add(1, Ordering::SeqCst);
            if self.unwind {
                panic!("delivery callback unwind");
            }
            self.events.lock().unwrap().push(event);
        }
    }
    struct ReleaseEvents(Arc<Mutex<Vec<Arc<NativeEvent>>>>);
    impl Drop for ReleaseEvents {
        fn drop(&mut self) {
            self.0
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clear();
        }
    }
    fn producer(bootstrap: &str, reports: Reports) -> BaseProducer<Reports> {
        ClientConfig::new()
            .set("bootstrap.servers", bootstrap)
            .set("message.max.bytes", "1000")
            .create_with_context(reports)
            .unwrap()
    }
    fn send(
        producer: &BaseProducer<Reports>,
        drops: &Arc<AtomicUsize>,
        topic: &str,
        payload: &[u8],
    ) -> bool {
        producer
            .send(
                BaseRecord::<(), _, _>::with_opaque_to(
                    topic,
                    Arc::new(Kept {
                        native_destroyed: vec![],
                        drops: drops.clone(),
                    }),
                )
                .payload(payload),
            )
            .is_ok()
    }
    fn poll_until(producer: &BaseProducer<Reports>, count: usize) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while producer.context().count.load(Ordering::SeqCst) < count {
            assert!(Instant::now() < deadline, "delivery reports");
            producer.poll(Duration::from_millis(50));
        }
    }
    #[test]
    fn nonempty_callback_follows_the_report_queue_until_replaced_or_dropped() {
        // No broker is configured, so a purge is the only source of events.
        let mut p: BaseProducer = ClientConfig::new().create().unwrap();
        let purge_one = |p: &BaseProducer| {
            assert!(p
                .send(BaseRecord::<(), _>::to("purged").payload(b"v"))
                .is_ok());
            p.purge(PurgeConfig::default().queue());
            let deadline = Instant::now() + Duration::from_secs(10);
            while p.queued_events() == 0 {
                assert!(Instant::now() < deadline, "the purged record is reported");
                std::thread::yield_now();
            }
        };
        let drain = |p: &BaseProducer| {
            while p.queued_events() > 0 {
                p.poll(Duration::ZERO);
            }
        };
        let counted = |p: &mut BaseProducer| {
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            p.set_nonempty_callback(move || {
                seen.fetch_add(1, Ordering::SeqCst);
            });
            calls
        };

        purge_one(&p);
        let first = counted(&mut p);
        assert_eq!(first.load(Ordering::SeqCst), 0, "already queued");
        purge_one(&p);
        assert_eq!(first.load(Ordering::SeqCst), 0, "still nonempty");
        drain(&p);
        purge_one(&p);
        assert_eq!(first.load(Ordering::SeqCst), 1);
        drain(&p);
        purge_one(&p);
        assert_eq!(first.load(Ordering::SeqCst), 2, "nonempty again");

        let second = counted(&mut p);
        assert_eq!(Arc::strong_count(&first), 1, "a replaced callback is freed");
        drain(&p);
        purge_one(&p);
        assert_eq!(first.load(Ordering::SeqCst), 2);
        assert_eq!(second.load(Ordering::SeqCst), 1);

        // Dropping the producer purges this record and reports it.
        drain(&p);
        assert!(p
            .send(BaseRecord::<(), _>::to("purged").payload(b"v"))
            .is_ok());
        drop(p);
        assert_eq!(second.load(Ordering::SeqCst), 1, "cleared before the purge");
        assert_eq!(Arc::strong_count(&second), 1);
    }
    #[test]
    fn delivery_opaques_return_at_the_callback_and_events_still_destroy() {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("keeps", 1, 1).unwrap();
        let bootstrap = cluster.bootstrap_servers();
        for success in [true, false] {
            let drops = Arc::new(AtomicUsize::new(0));
            let reports = Reports::default();
            let p = producer(
                if success { &bootstrap } else { "127.0.0.1:1" },
                reports.clone(),
            );
            let _release = ReleaseEvents(reports.events.clone());
            for _ in 0..3 {
                assert!(send(&p, &drops, "keeps", b"v"));
            }
            if !success {
                p.purge(PurgeConfig::default().queue().inflight());
            }
            poll_until(&p, 3);
            assert_eq!(
                drops.load(Ordering::SeqCst),
                3,
                "each opaque is reclaimed at its callback"
            );
            let probes: Vec<_> = {
                let events = reports.events.lock().unwrap();
                if !success {
                    assert!(
                        events
                            .windows(2)
                            .any(|pair| Arc::ptr_eq(&pair[0], &pair[1])),
                        "hold an actual multi-record event"
                    );
                }
                events.iter().map(|event| event.destruction_probe()).collect()
            };
            assert!(
                probes.iter().all(|probe| !probe.load(Ordering::SeqCst)),
                "held events stay native"
            );
            reports.events.lock().unwrap().clear();
            assert!(
                probes.iter().all(|probe| probe.load(Ordering::SeqCst)),
                "released events are destroyed"
            );
            assert!(!send(&p, &drops, "keeps", &[0; 2000]));
            assert_eq!(
                drops.load(Ordering::SeqCst),
                4,
                "refused send returns its original opaque"
            );
            drop(p);
            assert_eq!(drops.load(Ordering::SeqCst), 4);
        }
    }
    #[test]
    fn callback_unwind_reclaims_its_opaque() {
        let drops = Arc::new(AtomicUsize::new(0));
        let reports = Reports {
            unwind: true,
            ..Reports::default()
        };
        let p = producer("127.0.0.1:1", reports);
        assert!(send(&p, &drops, "unwind", b"v"));
        p.purge(PurgeConfig::default().queue().inflight());
        let end = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| poll_until(&p, 1)));
        assert!(end.is_err());
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        drop(p);
    }
    #[test]
    fn unread_report_opaques_are_reclaimed_after_native_destruction() {
        let drops = Arc::new(AtomicUsize::new(0));
        let reports = Reports::default();
        let p = producer("127.0.0.1:1", reports.clone());
        p.leave_reports_unread.store(true, Ordering::SeqCst);
        let probes = vec![
            p.client.native_client().destruction_probe(),
            p.queue.destruction_probe(),
        ];
        for _ in 0..3 {
            let keep = Arc::new(Kept {
                native_destroyed: probes.clone(),
                drops: drops.clone(),
            });
            assert!(p
                .send(BaseRecord::<(), _, _>::with_opaque_to("unread", keep).payload(b"v"))
                .is_ok());
        }
        drop(p); // Real upstream purge/flush; fixture leaves opaques unconverted.
        assert_eq!(reports.count.load(Ordering::SeqCst), 0);
        assert_eq!(drops.load(Ordering::SeqCst), 3);
    }
    static CONVERSIONS: AtomicUsize = AtomicUsize::new(0);
    struct Converted(usize);
    impl IntoOpaque for Converted {
        fn into_ptr(self) -> *mut c_void {
            Box::into_raw(Box::new(self)).cast()
        }
        unsafe fn from_ptr(ptr: *mut c_void) -> Self {
            CONVERSIONS.fetch_add(1, Ordering::SeqCst);
            *unsafe { Box::from_raw(ptr.cast::<Self>()) }
        }
    }
    struct Converting;
    impl ClientContext for Converting {}
    impl ProducerContext for Converting {
        type DeliveryOpaque = Converted;
        fn delivery(&self, _: &DeliveryResult<'_>, opaque: Converted) {
            assert!(opaque.0 < 3);
        }
    }
    #[test]
    fn unread_opaques_without_drop_glue_and_duplicate_encodings_are_reclaimed() {
        assert!(!mem::needs_drop::<Converted>());
        let p: BaseProducer<Converting> = ClientConfig::new()
            .set("bootstrap.servers", "127.0.0.1:1")
            .create_with_context(Converting)
            .unwrap();
        p.leave_reports_unread.store(true, Ordering::SeqCst);
        for i in 0..3 {
            assert!(p
                .send(
                    BaseRecord::<(), _, _>::with_opaque_to("converted", Converted(i)).payload(b"v")
                )
                .is_ok());
        }
        drop(p);
        assert_eq!(CONVERSIONS.load(Ordering::SeqCst), 3);
    }
    static DUPLICATE_CONVERSIONS: AtomicUsize = AtomicUsize::new(0);
    struct Duplicate(usize);
    impl IntoOpaque for Duplicate {
        fn into_ptr(self) -> *mut c_void {
            self.0 as *mut c_void
        }
        unsafe fn from_ptr(ptr: *mut c_void) -> Self {
            DUPLICATE_CONVERSIONS.fetch_add(1, Ordering::SeqCst);
            Duplicate(ptr as usize)
        }
    }
    struct Duplicating;
    impl ClientContext for Duplicating {}
    impl ProducerContext for Duplicating {
        type DeliveryOpaque = Duplicate;
        fn delivery(&self, _: &DeliveryResult<'_>, _: Duplicate) {
            panic!("reports deliberately unread");
        }
    }
    #[test]
    fn native_unread_duplicate_and_null_encodings_each_reclaim_once() {
        let p: BaseProducer<Duplicating> = ClientConfig::new()
            .set("bootstrap.servers", "127.0.0.1:1")
            .create_with_context(Duplicating)
            .unwrap();
        p.leave_reports_unread.store(true, Ordering::SeqCst);
        for encoding in [0, 0, 7, 7] {
            assert!(p
                .send(
                    BaseRecord::<(), _, _>::with_opaque_to("duplicates", Duplicate(encoding))
                        .payload(b"v")
                )
                .is_ok());
        }
        drop(p);
        assert_eq!(DUPLICATE_CONVERSIONS.load(Ordering::SeqCst), 4);
    }
}
