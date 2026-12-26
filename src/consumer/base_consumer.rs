//! Low-level consumers.

use std::ffi::{CStr, CString};
use std::fmt;
use std::mem::ManuallyDrop;
use std::os::raw::c_void;
use std::ptr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use log::{error, warn};
use rdkafka_sys as rdsys;
use rdkafka_sys::types::*;

use crate::admin::NativeEvent;
use crate::client::{Client, EventPollResult, NativeClient, NativeQueue, NonemptyCallback};
use crate::config::{
    ClientConfig, FromClientConfig, FromClientConfigAndContext, NativeClientConfig,
};
use crate::consumer::{
    CommitMode, Consumer, ConsumerContext, ConsumerGroupMetadata, DefaultConsumerContext,
    RebalanceProtocol,
};
use crate::error::{IsError, KafkaError, KafkaResult, RDKafkaError};
use crate::groups::GroupList;
use crate::log::trace;
use crate::message::{BorrowedMessage, Message};
use crate::metadata::Metadata;
use crate::topic_partition_list::{Offset, TopicPartitionList};
use crate::util::{cstr_to_owned, NativePtr, Timeout};

/// Returned native partitions and overall status, kept independently.
#[derive(Debug)]
pub struct PartitionOutcome {
    /// Actual mutated/answered partition list.
    pub partitions: TopicPartitionList,
    /// Overall native completion error, if any.
    pub error: Option<KafkaError>,
}
/// Per-partition and overall commit status. `PendingCommit` returns only actual native completion.
pub type CommitOutcome = PartitionOutcome;

/// The current conditions of one partition, read together with its position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionConditions {
    /// The partition's Metadata condition as the client last accepted it: the
    /// reason of a missing or invalid topic, a topic authorization error,
    /// an unknown topic or an unknown partition.
    pub metadata: Option<RDKafkaErrorCode>,
    /// The last error of an unresolved start-offset lookup the consumer is
    /// still retrying. Maintained only with `consumer.partition.conditions`.
    pub start: Option<RDKafkaErrorCode>,
}

/// One admitted commit's private reply queue and its consumer.
///
/// An empty poll is not completion. Dropping this owner releases observation,
/// not the native request: the commit can still take effect afterward.
pub struct PendingCommit<C: ConsumerContext = DefaultConsumerContext> {
    // Destroy the queue before the client it belongs to.
    queue: Option<NativeQueue>,
    _consumer: Arc<BaseConsumer<C>>,
}

impl<C: ConsumerContext> PendingCommit<C> {
    /// Waits for the actual native completion, retaining ownership on an empty
    /// poll. Once an outcome has been returned, subsequent polls return `None`.
    /// This never submits another commit.
    pub fn poll<T: Into<Timeout>>(&mut self, timeout: T) -> Option<CommitOutcome> {
        let event = unsafe { NativeEvent::from_ptr(self.queue.as_ref()?.poll(timeout)) }?;
        let outcome = commit_outcome(event);
        self.queue.take();
        Some(outcome)
    }
}

fn commit_outcome(event: NativeEvent) -> CommitOutcome {
    assert_eq!(
        unsafe { rdsys::rd_kafka_event_type(event.ptr()) },
        rdsys::RD_KAFKA_EVENT_OFFSET_COMMIT,
        "a private commit queue contains only OffsetCommit completion"
    );
    let status = unsafe { rdsys::rd_kafka_event_error(event.ptr()) };
    let parts = unsafe { rdsys::rd_kafka_event_topic_partition_list(event.ptr()) };
    let partitions = if parts.is_null() {
        TopicPartitionList::new()
    } else {
        unsafe { TopicPartitionList::from_ptr(rdsys::rd_kafka_topic_partition_list_copy(parts)) }
    };
    let error = status.is_error().then(|| unsafe {
        KafkaError::ConsumerCommit(status.into())
            .with_reply(rdsys::rd_kafka_event_broker_reply(event.ptr()))
    });
    PartitionOutcome { partitions, error }
}

/// Native seek evidence. An overall timeout does not discard completed partitions.
#[derive(Debug)]
pub struct SeekOutcome {
    /// The updated native per-partition replies.
    pub partitions: TopicPartitionList,
    /// The overall error while waiting for all replies.
    pub error: Option<KafkaError>,
}

/// A low-level consumer that requires manual polling.
///
/// This consumer must be periodically polled to make progress on rebalancing,
/// callbacks and to receive messages.
pub struct BaseConsumer<C = DefaultConsumerContext>
where
    C: ConsumerContext,
{
    // The queue reference belongs to the client and is dropped first.
    records: Option<NativeQueue>,
    client: Client<C>,
    queue: NativeQueue,
    group_id: Option<String>,
    nonempty_callback: Option<NonemptyCallback>,
}

impl<C> fmt::Debug for BaseConsumer<C>
where
    C: ConsumerContext,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BaseConsumer")
            .field("native_ptr", &self.client.native_ptr())
            .field("queue", &self.queue)
            .field("group_id", &self.group_id)
            .field("has_nonempty_callback", &self.nonempty_callback.is_some())
            .finish()
    }
}

impl FromClientConfig for BaseConsumer {
    fn from_config(config: &ClientConfig) -> KafkaResult<BaseConsumer> {
        BaseConsumer::from_config_and_context(config, DefaultConsumerContext)
    }
}

/// Creates a new `BaseConsumer` starting from a `ClientConfig`.
impl<C: ConsumerContext> FromClientConfigAndContext<C> for BaseConsumer<C> {
    fn from_config_and_context(config: &ClientConfig, context: C) -> KafkaResult<BaseConsumer<C>> {
        BaseConsumer::new(config, config.create_native_config()?, context)
    }
}

impl<C> BaseConsumer<C>
where
    C: ConsumerContext,
{
    /// Admits one commit and retains its completion queue and consumer.
    ///
    /// The input is copied by librdkafka during this call. Poll the returned
    /// owner to receive the actual overall and per-partition outcome. Dropping
    /// it does not cancel the commit or prove that it did not take effect.
    pub fn start_commit(
        self: &Arc<Self>,
        offsets: &TopicPartitionList,
    ) -> KafkaResult<PendingCommit<C>> {
        let queue = self.client.new_native_queue();
        let admission = unsafe {
            rdsys::rd_kafka_commit_queue(
                self.client.native_ptr(),
                offsets.ptr(),
                queue.ptr(),
                None,
                ptr::null_mut(),
            )
        };
        if admission.is_error() {
            return Err(KafkaError::ConsumerCommit(admission.into()));
        }
        Ok(PendingCommit {
            queue: Some(queue),
            _consumer: self.clone(),
        })
    }

    /// Fetches committed offsets without discarding partial native results.
    pub fn committed_offsets_with_outcome<T: Into<Timeout>>(
        &self,
        offsets: TopicPartitionList,
        timeout: T,
    ) -> PartitionOutcome {
        let mut native = ptr::null_mut();
        let status = unsafe {
            rdsys::rd_kafka_committed_with_error(
                self.client.native_ptr(),
                offsets.ptr(),
                timeout.into().as_millis(),
                &mut native,
            )
        };
        let native = unsafe { crate::error::RDKafkaError::from_ptr(native) };
        PartitionOutcome {
            partitions: offsets,
            error: status
                .is_error()
                .then(|| KafkaError::MetadataFetch(status.into()).with_native_error(&native)),
        }
    }
    /// Subscribes like [`Consumer::subscribe`] but keeps librdkafka's
    /// refusal code: a refused subscription, such as a repeated topic or an
    /// invalid pattern (`_INVALID_ARG`), is `KafkaError::Global(code)`.
    pub fn subscribe_checked(&self, topics: &[&str]) -> KafkaResult<()> {
        let status = self.subscribe_native(topics);
        if status.is_error() {
            Err(KafkaError::Global(status.into()))
        } else {
            Ok(())
        }
    }

    fn subscribe_native(&self, topics: &[&str]) -> RDKafkaRespErr {
        let mut tpl = TopicPartitionList::new();
        for topic in topics {
            tpl.add_topic_unassigned(topic);
        }
        unsafe { rdsys::rd_kafka_subscribe(self.client.native_ptr(), tpl.ptr()) }
    }

    /// Remove the subscription and retain the native status of this call.
    pub fn unsubscribe_checked(&self) -> KafkaResult<()> {
        let status = unsafe { rdsys::rd_kafka_unsubscribe(self.client.native_ptr()) };
        if status.is_error() {
            Err(KafkaError::Global(status.into()))
        } else {
            Ok(())
        }
    }

    /// Retains per-partition replies even when waiting for all replies fails.
    pub fn seek_partitions_with_outcome<T: Into<Timeout>>(
        &self,
        partitions: TopicPartitionList,
        timeout: T,
    ) -> SeekOutcome {
        let result = unsafe {
            RDKafkaError::from_ptr(rdsys::rd_kafka_seek_partitions(
                self.client.native_ptr(),
                partitions.ptr(),
                timeout.into().as_millis(),
            ))
        };
        let error = result
            .is_error()
            .then_some(KafkaError::SeekPartitions(result));
        SeekOutcome { partitions, error }
    }

    pub(crate) fn new(
        config: &ClientConfig,
        native_config: NativeClientConfig,
        context: C,
    ) -> KafkaResult<BaseConsumer<C>> {
        unsafe {
            rdsys::rd_kafka_conf_set_events(
                native_config.ptr(),
                rdsys::RD_KAFKA_EVENT_REBALANCE
                    | rdsys::RD_KAFKA_EVENT_OFFSET_COMMIT
                    | rdsys::RD_KAFKA_EVENT_STATS
                    | rdsys::RD_KAFKA_EVENT_ERROR,
            )
        };
        let client = Client::new(
            config,
            native_config,
            RDKafkaType::RD_KAFKA_CONSUMER,
            context,
        )?;

        let group_id = config.get("group.id").map(|s| s.to_string());
        // If a group.id is not specified, we won't redirect the main queue to the consumer queue,
        // allowing continued use of the consumer for fetching metadata and watermarks without the
        // need to specify a group.id
        let queue = if group_id.is_some() {
            // Redirect rdkafka's main queue to the consumer queue so that we only need to listen
            // to the consumer queue to observe events like rebalancings and stats.
            unsafe { rdsys::rd_kafka_poll_set_consumer(client.native_ptr()) };
            client.consumer_queue().ok_or_else(|| {
                KafkaError::ClientCreation("rdkafka consumer queue not available".to_string())
            })?
        } else {
            client.main_queue()
        };

        let records = unsafe {
            NativeQueue::from_ptr(rdsys::rd_kafka_queue_get_consumer_records(
                client.native_ptr(),
            ))
        };
        Ok(BaseConsumer {
            records,
            client,
            queue,
            group_id,
            nonempty_callback: None,
        })
    }

    /// Polls the consumer for new messages.
    ///
    /// It won't block for more than the specified timeout. Use zero `Duration` for non-blocking
    /// call. With no timeout it blocks until an event is received.
    ///
    /// This method should be called at regular intervals, even if no message is expected,
    /// to serve any queued events waiting to be handled. This is especially important for
    /// automatic consumer rebalance, as the rebalance function will be executed by the thread
    /// calling the poll() function.
    ///
    /// # Lifetime
    ///
    /// The returned message lives in the memory of the consumer and cannot outlive it.
    pub fn poll<T: Into<Timeout>>(&self, timeout: T) -> Option<KafkaResult<BorrowedMessage<'_>>> {
        self.poll_queue(self.get_queue(), timeout).into()
    }

    /// Returns the current position of each assigned partition together with
    /// its current conditions.
    ///
    /// The assignment is read once and each row is read from the existing
    /// partition handle; nothing is created. A partition whose handle is gone
    /// has offset `Offset::Invalid`, `UnknownPartition` as its error and no
    /// conditions. No broker request is sent. Reading the assignment can wait
    /// for the local group thread.
    pub fn position_with_conditions(
        &self,
    ) -> KafkaResult<(TopicPartitionList, Vec<PartitionConditions>)> {
        let tpl = self.assignment()?;
        let count = tpl.count();
        let mut metadata = vec![RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR; count];
        let mut start = vec![RDKafkaRespErr::RD_KAFKA_RESP_ERR_NO_ERROR; count];
        let error = unsafe {
            rdsys::rd_kafka_position_conditions(
                self.client.native_ptr(),
                tpl.ptr(),
                metadata.as_mut_ptr(),
                start.as_mut_ptr(),
            )
        };
        if error.is_error() {
            return Err(KafkaError::MetadataFetch(error.into()));
        }
        let condition = |code: RDKafkaRespErr| code.is_error().then_some(code.into());
        let conditions = metadata
            .into_iter()
            .zip(start)
            .map(|(metadata, start)| PartitionConditions {
                metadata: condition(metadata),
                start: condition(start),
            })
            .collect();
        Ok((tpl, conditions))
    }

    /// Polls the separate record queue without waiting.
    ///
    /// Set `enable.consumer.record.queue` before creating the consumer. Keep
    /// calling [Self::poll] to serve group membership and callbacks.
    pub fn poll_records(&self) -> Option<KafkaResult<BorrowedMessage<'_>>> {
        self.poll_queue(self.records.as_ref()?, Duration::ZERO)
            .into()
    }

    /// Number of events waiting for [`Self::poll`].
    pub fn queued_events(&self) -> usize {
        self.queue.len()
    }

    /// Number of operations waiting for [`Self::poll_records`], or `None`
    /// without a separate record queue.
    pub fn queued_records(&self) -> Option<usize> {
        self.records.as_ref().map(|queue| queue.len())
    }

    pub(crate) fn poll_queue<T: Into<Timeout>>(
        &self,
        queue: &NativeQueue,
        timeout: T,
    ) -> EventPollResult<KafkaResult<BorrowedMessage<'_>>> {
        let now = Instant::now();
        let initial_timeout = timeout.into();
        let mut timeout = initial_timeout;
        let min_poll_interval = self.context().main_queue_min_poll_interval();
        loop {
            let op_timeout = std::cmp::min(timeout, min_poll_interval);
            let maybe_event = self.client().poll_event(queue, op_timeout);
            match maybe_event {
                EventPollResult::Event(event) => {
                    let evtype = unsafe { rdsys::rd_kafka_event_type(event.ptr()) };
                    match evtype {
                        rdsys::RD_KAFKA_EVENT_FETCH => {
                            if let Some(result) = self.handle_fetch_event(event) {
                                return EventPollResult::Event(result);
                            }
                        }
                        rdsys::RD_KAFKA_EVENT_ERROR => {
                            if let Some(err) = self.handle_error_event(event) {
                                return EventPollResult::Event(Err(err));
                            }
                        }
                        rdsys::RD_KAFKA_EVENT_REBALANCE => {
                            self.handle_rebalance_event(event);
                            if timeout != Timeout::Never {
                                return EventPollResult::EventConsumed;
                            }
                        }
                        rdsys::RD_KAFKA_EVENT_OFFSET_COMMIT => {
                            self.handle_offset_commit_event(event);
                            if timeout != Timeout::Never {
                                return EventPollResult::EventConsumed;
                            }
                        }
                        _ => {
                            let evname = unsafe {
                                let evname = rdsys::rd_kafka_event_name(event.ptr());
                                CStr::from_ptr(evname).to_string_lossy()
                            };
                            warn!("Ignored event '{evname}' on consumer poll");
                        }
                    }
                }
                EventPollResult::None => {
                    timeout = initial_timeout.saturating_sub(now.elapsed());
                    if timeout.is_zero() {
                        return EventPollResult::None;
                    }
                }
                EventPollResult::EventConsumed => {
                    timeout = initial_timeout.saturating_sub(now.elapsed());
                    if timeout.is_zero() {
                        return EventPollResult::EventConsumed;
                    }
                }
            };
        }
    }

    fn handle_fetch_event(&self, event: NativeEvent) -> Option<KafkaResult<BorrowedMessage<'_>>> {
        unsafe {
            NativePtr::from_ptr(rdsys::rd_kafka_event_message_next(event.ptr()) as *mut _)
                .map(|ptr| BorrowedMessage::from_client(ptr, Arc::new(event), self.client()))
        }
    }

    fn handle_rebalance_event(&self, event: NativeEvent) {
        let err = unsafe { rdsys::rd_kafka_event_error(event.ptr()) };
        match err {
            rdsys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__ASSIGN_PARTITIONS
            | rdsys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__REVOKE_PARTITIONS => {
                let tpl = unsafe {
                    let native_tpl = rdsys::rd_kafka_event_topic_partition_list(event.ptr());
                    TopicPartitionList::from_ptr(native_tpl)
                };
                // The TPL is owned by the Event and will be destroyed when the event is destroyed.
                // Dropping it here will lead to double free.
                let mut tpl = ManuallyDrop::new(tpl);
                self.context().rebalance(self, err, &mut tpl);
            }
            _ => {
                let err = unsafe {
                    let err_name =
                        rdsys::rd_kafka_err2name(rdsys::rd_kafka_event_error(event.ptr()));
                    CStr::from_ptr(err_name).to_string_lossy()
                };
                warn!("invalid rebalance event: {err}");
            }
        }
    }

    fn handle_offset_commit_event(&self, event: NativeEvent) {
        let err = unsafe { rdsys::rd_kafka_event_error(event.ptr()) };
        let commit_error = if err.is_error() {
            Err(KafkaError::ConsumerCommit(err.into()))
        } else {
            Ok(())
        };

        let offsets = unsafe { rdsys::rd_kafka_event_topic_partition_list(event.ptr()) };
        if offsets.is_null() {
            let tpl = TopicPartitionList::new();
            self.context().commit_callback(commit_error, &tpl);
        } else {
            // The TPL is owned by the Event and will be destroyed when the event is destroyed.
            // Dropping it here will lead to double free.
            let tpl = ManuallyDrop::new(unsafe { TopicPartitionList::from_ptr(offsets) });
            self.context().commit_callback(commit_error, &tpl);
        }
    }

    fn handle_error_event(&self, event: NativeEvent) -> Option<KafkaError> {
        let rdkafka_err = unsafe { rdsys::rd_kafka_event_error(event.ptr()) };
        if rdkafka_err.is_error() {
            if rdkafka_err == rdsys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__PARTITION_EOF {
                let tp_ptr = unsafe { rdsys::rd_kafka_event_topic_partition(event.ptr()) };
                let partition = unsafe { (*tp_ptr).partition };
                unsafe { rdsys::rd_kafka_topic_partition_destroy(tp_ptr) };
                Some(KafkaError::PartitionEOF(partition))
            } else if unsafe { rdsys::rd_kafka_event_error_is_fatal(event.ptr()) } != 0 {
                Some(unsafe {
                    KafkaError::MessageConsumptionFatal(rdkafka_err.into())
                        .with_reply(rdsys::rd_kafka_event_broker_reply(event.ptr()))
                })
            } else if rdkafka_err == rdsys::rd_kafka_resp_err_t::RD_KAFKA_RESP_ERR__METADATA_LIMIT {
                let detail = unsafe {
                    std::ffi::CStr::from_ptr(rdsys::rd_kafka_event_error_string(event.ptr()))
                };
                Some(KafkaError::MetadataLimit(
                    detail.to_string_lossy().into_owned(),
                ))
            } else {
                Some(unsafe {
                    KafkaError::MessageConsumption(rdkafka_err.into())
                        .with_reply(rdsys::rd_kafka_event_broker_reply(event.ptr()))
                })
            }
        } else {
            None
        }
    }

    /// Returns an iterator over the available messages.
    ///
    /// It repeatedly calls [`poll`](#method.poll) with no timeout.
    ///
    /// Note that it's also possible to iterate over the consumer directly.
    ///
    /// # Examples
    ///
    /// All these are equivalent and will receive messages without timing out.
    ///
    /// ```rust,no_run
    /// # let consumer: rdkafka::consumer::BaseConsumer<_> = rdkafka::ClientConfig::new()
    /// #    .create()
    /// #    .unwrap();
    /// #
    /// loop {
    ///   let message = consumer.poll(None);
    ///   // Handle the message
    /// }
    /// ```
    ///
    /// ```rust,no_run
    /// # let consumer: rdkafka::consumer::BaseConsumer<_> = rdkafka::ClientConfig::new()
    /// #    .create()
    /// #    .unwrap();
    /// #
    /// for message in consumer.iter() {
    ///   // Handle the message
    /// }
    /// ```
    ///
    /// ```rust,no_run
    /// # let consumer: rdkafka::consumer::BaseConsumer<_> = rdkafka::ClientConfig::new()
    /// #    .create()
    /// #    .unwrap();
    /// #
    /// for message in &consumer {
    ///   // Handle the message
    /// }
    /// ```
    pub fn iter(&self) -> Iter<'_, C> {
        Iter(self)
    }

    pub(crate) fn get_queue(&self) -> &NativeQueue {
        &self.queue
    }

    /// Splits messages for the specified partition into their own queue.
    ///
    /// If the `topic` or `partition` is invalid, returns `None`.
    ///
    /// After calling this method, newly-fetched messages for the specified
    /// partition will be returned via [`PartitionQueue::poll`] rather than
    /// [`BaseConsumer::poll`]. Note that there may be buffered messages for the
    /// specified partition that will continue to be returned by
    /// `BaseConsumer::poll`. For best results, call `split_partition_queue`
    /// before the first call to `BaseConsumer::poll`.
    ///
    /// You must continue to call `BaseConsumer::poll`, even if no messages are
    /// expected, to serve callbacks.
    ///
    /// Note that calling [`Consumer::assign`] will deactivate any existing
    /// partition queues. You will need to call this method for every partition
    /// that should be split after every call to `assign`.
    ///
    /// Beware that this method is implemented for `&Arc<Self>`, not `&self`.
    /// You will need to wrap your consumer in an `Arc` in order to call this
    /// method. This design permits moving the partition queue to another thread
    /// while ensuring the partition queue does not outlive the consumer.
    pub fn split_partition_queue(
        self: &Arc<Self>,
        topic: &str,
        partition: i32,
    ) -> Option<PartitionQueue<C>> {
        let topic = match CString::new(topic) {
            Ok(topic) => topic,
            Err(_) => return None,
        };
        let queue = unsafe {
            NativeQueue::from_ptr(rdsys::rd_kafka_queue_get_partition(
                self.client.native_ptr(),
                topic.as_ptr(),
                partition,
            ))
        };
        queue.map(|queue| {
            unsafe { rdsys::rd_kafka_queue_forward(queue.ptr(), ptr::null_mut()) }
            PartitionQueue::new(self.clone(), queue)
        })
    }

    /// Close the queue used by a consumer.
    /// Only exposed for advanced usage of this API and should not be used under normal circumstances.
    pub fn close_queue(&self) -> KafkaResult<()> {
        let err = unsafe {
            RDKafkaError::from_ptr(rdsys::rd_kafka_consumer_close_queue(
                self.client.native_ptr(),
                self.queue.ptr(),
            ))
        };
        if err.is_error() {
            Err(KafkaError::ConsumerQueueClose(err.code()))
        } else {
            Ok(())
        }
    }

    /// Returns true if the consumer is closed, else false.
    pub fn closed(&self) -> bool {
        unsafe { rdsys::rd_kafka_consumer_closed(self.client.native_ptr()) == 1 }
    }

    pub(crate) fn native_client(&self) -> &NativeClient {
        self.client.native_client()
    }

    /// Sets a callback that will be invoked whenever the queue, or the separate
    /// record queue if there is one, becomes nonempty.
    ///
    /// It is not invoked for events already queued, nor again until the queue
    /// has been emptied: read [`Self::queued_events`] and
    /// [`Self::queued_records`] before waiting for it. It runs on a librdkafka
    /// thread that holds the queue's lock, so it must not call the client,
    /// block or panic. Replacing it or dropping the consumer drops it once it
    /// can no longer run.
    pub fn set_nonempty_callback<F>(&mut self, f: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        let f: NonemptyCallback = Box::new(Box::new(f));
        // SAFETY: `f` is kept until the next call replaces it on every queue
        // or `Drop` clears it.
        unsafe {
            self.queue.set_nonempty_callback(&f);
            if let Some(records) = &self.records {
                records.set_nonempty_callback(&f);
            }
        }
        self.nonempty_callback = Some(f);
    }
}

impl<C> Consumer<C> for BaseConsumer<C>
where
    C: ConsumerContext,
{
    fn client(&self) -> &Client<C> {
        &self.client
    }

    fn group_metadata(&self) -> Option<ConsumerGroupMetadata> {
        let ptr = unsafe {
            NativePtr::from_ptr(rdsys::rd_kafka_consumer_group_metadata(
                self.client.native_ptr(),
            ))
        }?;
        Some(ConsumerGroupMetadata(ptr))
    }

    fn subscribe(&self, topics: &[&str]) -> KafkaResult<()> {
        let ret_code = self.subscribe_native(topics);
        if ret_code.is_error() {
            let error = unsafe { cstr_to_owned(rdsys::rd_kafka_err2str(ret_code)) };
            return Err(KafkaError::Subscription(error));
        };
        Ok(())
    }

    fn unsubscribe(&self) {
        unsafe { rdsys::rd_kafka_unsubscribe(self.client.native_ptr()) };
    }

    fn assign(&self, assignment: &TopicPartitionList) -> KafkaResult<()> {
        let ret_code =
            unsafe { rdsys::rd_kafka_assign(self.client.native_ptr(), assignment.ptr()) };
        if ret_code.is_error() {
            let error = unsafe { cstr_to_owned(rdsys::rd_kafka_err2str(ret_code)) };
            return Err(KafkaError::Subscription(error));
        };
        Ok(())
    }

    fn unassign(&self) -> KafkaResult<()> {
        // Passing null to assign clears the current static assignments list
        let ret_code = unsafe { rdsys::rd_kafka_assign(self.client.native_ptr(), ptr::null()) };
        if ret_code.is_error() {
            let error = unsafe { cstr_to_owned(rdsys::rd_kafka_err2str(ret_code)) };
            return Err(KafkaError::Subscription(error));
        };
        Ok(())
    }

    fn incremental_assign(&self, assignment: &TopicPartitionList) -> KafkaResult<()> {
        let ret = unsafe {
            RDKafkaError::from_ptr(rdsys::rd_kafka_incremental_assign(
                self.client.native_ptr(),
                assignment.ptr(),
            ))
        };
        if ret.is_error() {
            let error = ret.name();
            return Err(KafkaError::Subscription(error));
        };
        Ok(())
    }

    fn incremental_unassign(&self, assignment: &TopicPartitionList) -> KafkaResult<()> {
        let ret = unsafe {
            RDKafkaError::from_ptr(rdsys::rd_kafka_incremental_unassign(
                self.client.native_ptr(),
                assignment.ptr(),
            ))
        };
        if ret.is_error() {
            let error = ret.name();
            return Err(KafkaError::Subscription(error));
        };
        Ok(())
    }

    fn seek<T: Into<Timeout>>(
        &self,
        topic: &str,
        partition: i32,
        offset: Offset,
        timeout: T,
    ) -> KafkaResult<()> {
        let topic = self.client.native_topic(topic)?;
        let ret_code = match offset.to_raw() {
            Some(offset) => unsafe {
                rdsys::rd_kafka_seek(topic.ptr(), partition, offset, timeout.into().as_millis())
            },
            None => return Err(KafkaError::Seek("Local: Unrepresentable offset".into())),
        };
        if ret_code.is_error() {
            let error = unsafe { cstr_to_owned(rdsys::rd_kafka_err2str(ret_code)) };
            return Err(KafkaError::Seek(error));
        };
        Ok(())
    }

    fn seek_partitions<T: Into<Timeout>>(
        &self,
        topic_partition_list: TopicPartitionList,
        timeout: T,
    ) -> KafkaResult<TopicPartitionList> {
        let ret = unsafe {
            RDKafkaError::from_ptr(rdsys::rd_kafka_seek_partitions(
                self.client.native_ptr(),
                topic_partition_list.ptr(),
                timeout.into().as_millis(),
            ))
        };
        if ret.is_error() {
            let error = ret.name();
            return Err(KafkaError::Seek(error));
        }
        Ok(topic_partition_list)
    }

    fn commit(
        &self,
        topic_partition_list: &TopicPartitionList,
        mode: CommitMode,
    ) -> KafkaResult<()> {
        let error = unsafe {
            rdsys::rd_kafka_commit(
                self.client.native_ptr(),
                topic_partition_list.ptr(),
                mode as i32,
            )
        };
        if error.is_error() {
            Err(KafkaError::ConsumerCommit(error.into()))
        } else {
            Ok(())
        }
    }

    fn commit_consumer_state(&self, mode: CommitMode) -> KafkaResult<()> {
        let error = unsafe {
            rdsys::rd_kafka_commit(self.client.native_ptr(), ptr::null_mut(), mode as i32)
        };
        if error.is_error() {
            Err(KafkaError::ConsumerCommit(error.into()))
        } else {
            Ok(())
        }
    }

    fn commit_message(&self, message: &BorrowedMessage<'_>, mode: CommitMode) -> KafkaResult<()> {
        let error = unsafe {
            rdsys::rd_kafka_commit_message(self.client.native_ptr(), message.ptr(), mode as i32)
        };
        if error.is_error() {
            Err(KafkaError::ConsumerCommit(error.into()))
        } else {
            Ok(())
        }
    }

    fn store_offset(&self, topic: &str, partition: i32, offset: i64) -> KafkaResult<()> {
        let topic = self.client.native_topic(topic)?;
        let error = unsafe { rdsys::rd_kafka_offset_store(topic.ptr(), partition, offset) };
        if error.is_error() {
            Err(KafkaError::StoreOffset(error.into()))
        } else {
            Ok(())
        }
    }

    fn store_offset_from_message(&self, message: &BorrowedMessage<'_>) -> KafkaResult<()> {
        let error = unsafe {
            rdsys::rd_kafka_offset_store(message.topic_ptr(), message.partition(), message.offset())
        };
        if error.is_error() {
            Err(KafkaError::StoreOffset(error.into()))
        } else {
            Ok(())
        }
    }

    fn store_offsets(&self, tpl: &TopicPartitionList) -> KafkaResult<()> {
        let error = unsafe { rdsys::rd_kafka_offsets_store(self.client.native_ptr(), tpl.ptr()) };
        if error.is_error() {
            Err(KafkaError::StoreOffset(error.into()))
        } else {
            Ok(())
        }
    }

    fn subscription(&self) -> KafkaResult<TopicPartitionList> {
        let mut tpl_ptr = ptr::null_mut();
        let error = unsafe { rdsys::rd_kafka_subscription(self.client.native_ptr(), &mut tpl_ptr) };

        if error.is_error() {
            Err(KafkaError::MetadataFetch(error.into()))
        } else {
            Ok(unsafe { TopicPartitionList::from_ptr(tpl_ptr) })
        }
    }

    fn assignment(&self) -> KafkaResult<TopicPartitionList> {
        let mut tpl_ptr = ptr::null_mut();
        let error = unsafe { rdsys::rd_kafka_assignment(self.client.native_ptr(), &mut tpl_ptr) };

        if error.is_error() {
            Err(KafkaError::MetadataFetch(error.into()))
        } else {
            Ok(unsafe { TopicPartitionList::from_ptr(tpl_ptr) })
        }
    }

    fn assignment_lost(&self) -> bool {
        unsafe { rdsys::rd_kafka_assignment_lost(self.client.native_ptr()) == 1 }
    }

    fn committed<T: Into<Timeout>>(&self, timeout: T) -> KafkaResult<TopicPartitionList> {
        let mut tpl_ptr = ptr::null_mut();
        let assignment_error =
            unsafe { rdsys::rd_kafka_assignment(self.client.native_ptr(), &mut tpl_ptr) };
        if assignment_error.is_error() {
            return Err(KafkaError::MetadataFetch(assignment_error.into()));
        }

        self.committed_offsets(unsafe { TopicPartitionList::from_ptr(tpl_ptr) }, timeout)
    }

    fn committed_offsets<T: Into<Timeout>>(
        &self,
        tpl: TopicPartitionList,
        timeout: T,
    ) -> KafkaResult<TopicPartitionList> {
        let outcome = self.committed_offsets_with_outcome(tpl, timeout);
        match outcome.error {
            Some(error) => Err(error),
            None => Ok(outcome.partitions),
        }
    }

    fn offsets_for_timestamp<T: Into<Timeout>>(
        &self,
        timestamp: i64,
        timeout: T,
    ) -> KafkaResult<TopicPartitionList> {
        let mut tpl_ptr = ptr::null_mut();
        let assignment_error =
            unsafe { rdsys::rd_kafka_assignment(self.client.native_ptr(), &mut tpl_ptr) };
        if assignment_error.is_error() {
            return Err(KafkaError::MetadataFetch(assignment_error.into()));
        }
        let mut tpl = unsafe { TopicPartitionList::from_ptr(tpl_ptr) };

        // Set the timestamp we want in the offset field for every partition as
        // librdkafka expects.
        tpl.set_all_offsets(Offset::Offset(timestamp))?;

        self.offsets_for_times(tpl, timeout)
    }

    // `timestamps` is a `TopicPartitionList` with timestamps instead of
    // offsets.
    fn offsets_for_times<T: Into<Timeout>>(
        &self,
        timestamps: TopicPartitionList,
        timeout: T,
    ) -> KafkaResult<TopicPartitionList> {
        let outcome = self
            .client
            .offsets_for_times_with_outcome(timestamps, timeout);
        match outcome.error {
            Some(error) => Err(error),
            None => Ok(outcome.partitions),
        }
    }

    fn position(&self) -> KafkaResult<TopicPartitionList> {
        let tpl = self.assignment()?;
        let error = unsafe { rdsys::rd_kafka_position(self.client.native_ptr(), tpl.ptr()) };
        if error.is_error() {
            Err(KafkaError::MetadataFetch(error.into()))
        } else {
            Ok(tpl)
        }
    }

    fn fetch_metadata<T: Into<Timeout>>(
        &self,
        topic: Option<&str>,
        timeout: T,
    ) -> KafkaResult<Metadata> {
        self.client.fetch_metadata(topic, timeout)
    }

    fn fetch_watermarks<T: Into<Timeout>>(
        &self,
        topic: &str,
        partition: i32,
        timeout: T,
    ) -> KafkaResult<(i64, i64)> {
        self.client.fetch_watermarks(topic, partition, timeout)
    }

    fn fetch_group_list<T: Into<Timeout>>(
        &self,
        group: Option<&str>,
        timeout: T,
    ) -> KafkaResult<GroupList> {
        self.client.fetch_group_list(group, timeout)
    }

    fn pause(&self, partitions: &TopicPartitionList) -> KafkaResult<()> {
        let ret_code =
            unsafe { rdsys::rd_kafka_pause_partitions(self.client.native_ptr(), partitions.ptr()) };
        if ret_code.is_error() {
            let error = unsafe { cstr_to_owned(rdsys::rd_kafka_err2str(ret_code)) };
            return Err(KafkaError::PauseResume(error));
        };
        Ok(())
    }

    fn resume(&self, partitions: &TopicPartitionList) -> KafkaResult<()> {
        let ret_code = unsafe {
            rdsys::rd_kafka_resume_partitions(self.client.native_ptr(), partitions.ptr())
        };
        if ret_code.is_error() {
            let error = unsafe { cstr_to_owned(rdsys::rd_kafka_err2str(ret_code)) };
            return Err(KafkaError::PauseResume(error));
        };
        Ok(())
    }

    fn rebalance_protocol(&self) -> RebalanceProtocol {
        self.client.native_client().rebalance_protocol()
    }
}

impl<C> Drop for BaseConsumer<C>
where
    C: ConsumerContext,
{
    fn drop(&mut self) {
        self.queue.clear_nonempty_callback();
        if let Some(records) = &self.records {
            records.clear_nonempty_callback();
        }

        trace!("Destroying consumer: {:?}", self.client.native_ptr());
        if self.group_id.is_some() && self.client.context().supplied_transport().is_none() {
            if let Err(err) = self.close_queue() {
                error!("Failed to close consumer queue on drop: {}", err);
            } else {
                while !self.closed() {
                    self.poll(Duration::from_millis(100));
                }
            }
        }
        trace!("Consumer destroyed: {:?}", self.client.native_ptr());
    }
}

/// A convenience iterator over the messages in a [`BaseConsumer`].
///
/// Each call to [`Iter::next`] simply calls [`BaseConsumer::poll`] with an
/// infinite timeout.
pub struct Iter<'a, C>(&'a BaseConsumer<C>)
where
    C: ConsumerContext;

impl<'a, C> Iterator for Iter<'a, C>
where
    C: ConsumerContext,
{
    type Item = KafkaResult<BorrowedMessage<'a>>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if let Some(item) = self.0.poll(None) {
                return Some(item);
            }
        }
    }
}

impl<'a, C> IntoIterator for &'a BaseConsumer<C>
where
    C: ConsumerContext,
{
    type Item = KafkaResult<BorrowedMessage<'a>>;
    type IntoIter = Iter<'a, C>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// A message queue for a single partition.
pub struct PartitionQueue<C>
where
    C: ConsumerContext,
{
    consumer: Arc<BaseConsumer<C>>,
    pub(crate) queue: NativeQueue,
    nonempty_callback: Option<Box<Box<dyn Fn() + Send + Sync>>>,
}

impl<C> PartitionQueue<C>
where
    C: ConsumerContext,
{
    pub(crate) fn new(consumer: Arc<BaseConsumer<C>>, queue: NativeQueue) -> Self {
        PartitionQueue {
            consumer,
            queue,
            nonempty_callback: None,
        }
    }

    /// Polls the partition for new messages.
    ///
    /// The `timeout` parameter controls how long to block if no messages are
    /// available.
    ///
    /// Remember that you must also call [`BaseConsumer::poll`] on the
    /// associated consumer regularly, even if no messages are expected, to
    /// serve events.
    pub fn poll<T: Into<Timeout>>(&self, timeout: T) -> Option<KafkaResult<BorrowedMessage<'_>>> {
        self.consumer.poll_queue(&self.queue, timeout).into()
    }

    /// Sets a callback that will be invoked whenever the queue becomes
    /// nonempty.
    pub fn set_nonempty_callback<F>(&mut self, f: F)
    where
        F: Fn() + Send + Sync + 'static,
    {
        // SAFETY: we keep `F` alive until the next call to
        // `rd_kafka_queue_cb_event_enable`. That might be the next call to
        // `set_nonempty_callback` or it might be when the queue is dropped. The
        // double indirection is required because `&dyn Fn` is a fat pointer.

        unsafe extern "C" fn native_message_queue_nonempty_cb(
            _: *mut RDKafka,
            opaque_ptr: *mut c_void,
        ) {
            let f = opaque_ptr as *const *const (dyn Fn() + Send + Sync);
            (**f)();
        }

        let f: Box<Box<dyn Fn() + Send + Sync>> = Box::new(Box::new(f));
        unsafe {
            rdsys::rd_kafka_queue_cb_event_enable(
                self.queue.ptr(),
                Some(native_message_queue_nonempty_cb),
                &*f as *const _ as *mut c_void,
            )
        }
        self.nonempty_callback = Some(f);
    }
}

impl<C> Drop for PartitionQueue<C>
where
    C: ConsumerContext,
{
    fn drop(&mut self) {
        unsafe { rdsys::rd_kafka_queue_cb_event_enable(self.queue.ptr(), None, ptr::null_mut()) }
    }
}

#[cfg(test)]
mod pending_commit_tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    };

    struct Context {
        queue: Arc<Mutex<Option<Arc<AtomicBool>>>>,
    }
    impl crate::client::ClientContext for Context {}
    impl ConsumerContext for Context {}
    impl Drop for Context {
        fn drop(&mut self) {
            assert!(
                self.queue
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .load(Ordering::Acquire),
                "private commit queue is destroyed before its consumer"
            );
        }
    }

    #[test]
    fn an_already_queued_commit_pins_its_client_and_destroys_its_queue_first() {
        let cluster = crate::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        let queue = Arc::new(Mutex::new(None));
        let consumer: Arc<BaseConsumer<Context>> = Arc::new(
            ClientConfig::new()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .set("group.id", "pending-owner")
                .set("enable.auto.commit", "false")
                .create_with_context(Context {
                    queue: queue.clone(),
                })
                .unwrap(),
        );
        let destroyed = consumer.client.native_client().destruction_probe();
        let mut offsets = TopicPartitionList::new();
        offsets
            .add_partition_offset("t", 0, Offset::Offset(41))
            .unwrap();
        let mut pending = consumer.start_commit(&offsets).unwrap();
        let private = pending.queue.as_ref().unwrap();
        let queue_destroyed = private.destruction_probe();
        *queue.lock().unwrap() = Some(queue_destroyed.clone());
        drop(consumer);
        assert!(!destroyed.load(Ordering::Acquire));
        // Observe the actual queue state before the first poll, not an assumed
        // elapsed interval. Native mock I/O runs independently of this thread.
        let deadline = Instant::now() + Duration::from_secs(5);
        while unsafe { rdsys::rd_kafka_queue_length(private.ptr()) } == 0 {
            assert!(Instant::now() < deadline, "native commit did not complete");
            std::thread::yield_now();
        }
        let outcome = pending.poll(Duration::ZERO).unwrap();
        assert!(outcome.error.is_none());
        assert_eq!(
            outcome.partitions.elements()[0].offset(),
            Offset::Offset(41)
        );
        assert!(queue_destroyed.load(Ordering::Acquire));
        assert!(!destroyed.load(Ordering::Acquire));
        assert!(pending.poll(Duration::ZERO).is_none());
        drop(pending);
        assert!(destroyed.load(Ordering::Acquire));
    }

    #[test]
    fn start_commit_returns_native_admission_refusal_without_a_group() {
        let consumer: Arc<BaseConsumer> = Arc::new(ClientConfig::new().create().unwrap());
        let mut offsets = TopicPartitionList::new();
        offsets
            .add_partition_offset("t", 0, Offset::Offset(1))
            .unwrap();
        let error = consumer.start_commit(&offsets).err().unwrap();
        assert_eq!(
            error.rdkafka_error_code(),
            Some(RDKafkaErrorCode::UnknownGroup)
        );
    }
}

#[cfg(test)]
mod record_queue_tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn wait(what: &str, ready: impl Fn() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !ready() {
            assert!(Instant::now() < deadline, "{what}");
            std::thread::yield_now();
        }
    }

    #[test]
    fn nonempty_callback_reports_a_record_without_a_group_event() {
        let cluster = crate::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        let mut consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .set("group.id", "record-callback")
            .set("enable.auto.commit", "false")
            .set("enable.consumer.record.queue", "true")
            .create()
            .unwrap();
        let mut partitions = TopicPartitionList::new();
        partitions
            .add_partition_offset("t", 0, Offset::Beginning)
            .unwrap();
        consumer.assign(&partitions).unwrap();
        let counted = |consumer: &mut BaseConsumer| {
            let calls = Arc::new(AtomicUsize::new(0));
            let seen = calls.clone();
            consumer.set_nonempty_callback(move || {
                seen.fetch_add(1, Ordering::SeqCst);
            });
            calls
        };
        let writer: crate::producer::BaseProducer = ClientConfig::new()
            .set("bootstrap.servers", cluster.bootstrap_servers())
            .create()
            .unwrap();
        let write = || {
            assert!(writer
                .send(
                    crate::producer::BaseRecord::<(), _>::to("t")
                        .partition(0)
                        .payload(b"v")
                )
                .is_ok());
        };

        let first = counted(&mut consumer);
        write();
        wait("the record is queued", || {
            consumer.queued_records() == Some(1)
        });
        assert_eq!(consumer.queued_events(), 0);
        assert_eq!(first.load(Ordering::SeqCst), 1);

        // Both queues give up the callback they replace.
        let second = counted(&mut consumer);
        assert_eq!(Arc::strong_count(&first), 1);
        assert!(consumer.poll_records().unwrap().is_ok());
        write();
        wait("the next record is queued", || {
            consumer.queued_records() == Some(1)
        });
        assert_eq!(first.load(Ordering::SeqCst), 1);
        assert_eq!(second.load(Ordering::SeqCst), 1);
        drop(consumer);
        assert_eq!(Arc::strong_count(&second), 1);
    }

    #[test]
    fn nonempty_callback_reports_a_group_queue_event() {
        // Nothing listens here, so the broker failure is the event.
        let mut consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", "127.0.0.1:1")
            .set("group.id", "event-callback")
            .set("enable.consumer.record.queue", "true")
            .create()
            .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let seen = calls.clone();
        consumer.set_nonempty_callback(move || {
            seen.fetch_add(1, Ordering::SeqCst);
        });
        wait("a broker failure is queued", || {
            // An event queued before the callback was set hides the next one.
            while consumer.queued_events() > 0 && calls.load(Ordering::SeqCst) == 0 {
                let _ = consumer.poll(Duration::ZERO);
            }
            calls.load(Ordering::SeqCst) > 0
        });
        assert_eq!(consumer.queued_records(), Some(0));
        drop(consumer);
        assert_eq!(Arc::strong_count(&calls), 1);
    }

    #[test]
    fn consumer_owns_record_queue_until_native_disposal() {
        let consumer: BaseConsumer = ClientConfig::new()
            .set("group.id", "record-queue-owner")
            .set("enable.consumer.record.queue", "true")
            .create()
            .unwrap();
        let records = consumer.records.as_ref().unwrap().destruction_probe();
        let native = consumer.client.native_client().destruction_probe();
        assert!(consumer.poll_records().is_none());
        assert!(!records.load(Ordering::Acquire));
        assert!(!native.load(Ordering::Acquire));
        drop(consumer);
        assert!(records.load(Ordering::Acquire));
        assert!(native.load(Ordering::Acquire));

        let default: BaseConsumer = ClientConfig::new()
            .set("group.id", "default-queue-owner")
            .create()
            .unwrap();
        assert!(default.records.is_none());
        assert!(default.poll_records().is_none());
    }
}
