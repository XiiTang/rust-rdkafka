//! Decoder-backed error fidelity. No external broker or synthetic reply setter.
use rdkafka::{
    admin::{
        AdminClient, AdminOptions, AlterConfig, NewPartitions, NewTopic, ResourceSpecifier,
        TopicReplication,
    },
    client::DefaultClientContext,
    consumer::{BaseConsumer, Consumer},
    error::{RDKafkaErrorCode, ReplyTarget},
    topic_partition_list::Offset,
    ClientConfig, TopicPartitionList,
};
use std::{
    io::{Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    thread,
    time::Duration,
};
const WAIT: Duration = Duration::from_secs(5);
fn string(out: &mut Vec<u8>, s: &str) {
    out.extend_from_slice(&(s.len() as i16).to_be_bytes());
    out.extend_from_slice(s.as_bytes());
}
fn i16v(out: &mut Vec<u8>, v: i16) {
    out.extend_from_slice(&v.to_be_bytes());
}
fn i32v(out: &mut Vec<u8>, v: i32) {
    out.extend_from_slice(&v.to_be_bytes());
}
fn i64v(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_be_bytes());
}
type Handler = dyn Fn(i16, i16, &[u8], &mut Vec<u8>) + Send + Sync;
type Brokers = Arc<Mutex<Vec<(i32, u16)>>>;
struct Peer {
    address: String,
    stop: Arc<AtomicBool>,
    sockets: Arc<Mutex<Vec<TcpStream>>>,
    thread: Option<thread::JoinHandle<()>>,
}
impl Peer {
    fn new(handler: impl Fn(i16, i16, &[u8], &mut Vec<u8>) + Send + Sync + 'static) -> Self {
        Self::with_brokers(None, handler)
    }
    fn with_brokers(
        brokers: Option<Brokers>,
        handler: impl Fn(i16, i16, &[u8], &mut Vec<u8>) + Send + Sync + 'static,
    ) -> Self {
        Self::with_transaction_version(brokers, None, handler)
    }
    fn with_transaction_version(
        brokers: Option<Brokers>,
        txn: Option<i16>,
        handler: impl Fn(i16, i16, &[u8], &mut Vec<u8>) + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let address = format!("127.0.0.1:{port}");
        let brokers = brokers.unwrap_or_else(|| Arc::new(Mutex::new(vec![(1, port)])));
        let stop = Arc::new(AtomicBool::new(false));
        let sockets = Arc::new(Mutex::new(Vec::new()));
        let handler: Arc<Handler> = Arc::new(handler);
        let thread = thread::spawn({
            let stop = stop.clone();
            let sockets = sockets.clone();
            move || {
                let mut workers = Vec::new();
                for incoming in listener.incoming() {
                    if stop.load(Ordering::Acquire) {
                        break;
                    }
                    let mut socket = incoming.unwrap();
                    sockets.lock().unwrap().push(socket.try_clone().unwrap());
                    let handler = handler.clone();
                    let brokers = brokers.clone();
                    workers.push(thread::spawn(move || {
                        let mut size = [0; 4];
                        while socket.read_exact(&mut size).is_ok() {
                            let size = u32::from_be_bytes(size) as usize;
                            assert!(size < 1 << 20);
                            let mut request = vec![0; size];
                            socket.read_exact(&mut request).unwrap();
                            let api = i16::from_be_bytes(request[..2].try_into().unwrap());
                            let version = i16::from_be_bytes(request[2..4].try_into().unwrap());
                            let mut response = request[4..8].to_vec();
                            match api {
                                18 => {
                                    i16v(&mut response, if version == 0 { 0 } else { 35 });
                                    let mut apis = vec![
                                        (18, 0),
                                        (17, 1),
                                        (36, 2),
                                        (3, 1),
                                        (10, i16::from(txn.is_some())),
                                        (19, 1),
                                        (20, 0),
                                        (37, 0),
                                        (32, 0),
                                        (33, 0),
                                        (42, 0),
                                        (21, 0),
                                        (8, 2),
                                        (9, 2),
                                        (2, 1),
                                        (16, 0),
                                        (15, 0),
                                    ];
                                    if let Some(max) = txn {
                                        apis.extend([
                                            (0, 3),
                                            (1, 0),
                                            (11, 0),
                                            (12, 0),
                                            (13, 0),
                                            (14, 0),
                                            (22, 0),
                                            (24, 0),
                                            (25, 0),
                                            (26, 0),
                                            (28, max),
                                        ]);
                                    }
                                    i32v(
                                        &mut response,
                                        if version == 0 { apis.len() as i32 } else { 0 },
                                    );
                                    if version == 0 {
                                        for (api, max) in apis {
                                            i16v(&mut response, api);
                                            i16v(&mut response, if api == 36 { 2 } else { 0 });
                                            i16v(&mut response, max);
                                        }
                                    }
                                }
                                3 => {
                                    let brokers = brokers.lock().unwrap();
                                    i32v(&mut response, brokers.len() as i32);
                                    for &(id, port) in brokers.iter() {
                                        i32v(&mut response, id);
                                        string(&mut response, "127.0.0.1");
                                        i32v(&mut response, i32::from(port));
                                        if version >= 1 {
                                            i16v(&mut response, -1);
                                        }
                                    }
                                    if version >= 1 {
                                        i32v(&mut response, 1);
                                    }
                                    i32v(&mut response, 1);
                                    i16v(&mut response, 0);
                                    string(&mut response, "t");
                                    if version >= 1 {
                                        response.push(0);
                                    }
                                    i32v(&mut response, 3);
                                    for partition in 0..3 {
                                        i16v(&mut response, 0);
                                        i32v(&mut response, partition);
                                        i32v(&mut response, 1);
                                        i32v(&mut response, 1);
                                        i32v(&mut response, 1);
                                        i32v(&mut response, 1);
                                        i32v(&mut response, 1);
                                    }
                                }
                                10 => {
                                    if version == 1 {
                                        i32v(&mut response, 0);
                                    }
                                    i16v(&mut response, 0);
                                    if version == 1 {
                                        i16v(&mut response, -1);
                                    }
                                    i32v(&mut response, 1);
                                    string(&mut response, "127.0.0.1");
                                    i32v(&mut response, i32::from(port));
                                }
                                _ => handler(api, version, &request, &mut response),
                            }
                            if socket
                                .write_all(&(response.len() as i32).to_be_bytes())
                                .is_err()
                            {
                                break;
                            }
                            if socket.write_all(&response).is_err() {
                                break;
                            }
                        }
                    }));
                }
                for worker in workers {
                    worker.join().unwrap();
                }
            }
        });
        Self {
            address,
            stop,
            sockets,
            thread: Some(thread),
        }
    }
    fn config(&self) -> ClientConfig {
        let mut c = ClientConfig::new();
        c.set("bootstrap.servers", &self.address)
            .set("group.id", "g")
            .set("enable.auto.commit", "false")
            .set("enable.auto.offset.store", "false")
            .set("socket.timeout.ms", "1500");
        c
    }
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        for socket in self.sockets.lock().unwrap().iter() {
            let _ = socket.shutdown(Shutdown::Both);
        }
        let _ = TcpStream::connect(&self.address);
        self.thread.take().unwrap().join().unwrap();
    }
}

#[tokio::test]
async fn admin_results_keep_resource_errors() {
    let peer = Peer::new(|api, _, _, out| match api {
        19 | 20 | 37 => {
            if api == 37 {
                i32v(out, 0);
            }
            i32v(out, 2);
            for (name, code) in [("two", 30000), ("one", 7)] {
                string(out, name);
                i16v(out, code);
                if api != 20 {
                    string(out, " actual\0explanation ");
                }
            }
        }
        32 | 33 => {
            i32v(out, 0);
            i32v(out, 2);
            for name in ["two", "one"] {
                i16v(out, 29);
                string(out, " actual\0explanation ");
                out.push(2);
                string(out, name);
                if api == 32 {
                    i32v(out, 0);
                }
            }
        }
        42 => {
            i32v(out, 0);
            i32v(out, 1);
            string(out, "g");
            i16v(out, 69);
        }
        21 => {
            i32v(out, 0);
            i32v(out, 1);
            string(out, "t");
            i32v(out, 1);
            i32v(out, 0);
            i64v(out, 23);
            i16v(out, 29);
        }
        _ => panic!("unexpected API {api}"),
    });
    let admin: AdminClient<DefaultClientContext> = peer.config().create().unwrap();
    let opts = AdminOptions::new()
        .request_timeout(Some(WAIT))
        .operation_timeout(Some(Duration::ZERO));
    let topics = [
        NewTopic::new("one", 1, TopicReplication::Fixed(1)),
        NewTopic::new("two", 1, TopicReplication::Fixed(1)),
    ];
    let created = admin.create_topics(&topics, &opts).await.unwrap();
    let deleted = admin.delete_topics(&["one", "two"], &opts).await.unwrap();
    let expanded = admin
        .create_partitions(
            &[NewPartitions::new("one", 2), NewPartitions::new("two", 2)],
            &opts,
        )
        .await
        .unwrap();
    for results in [&created, &deleted, &expanded] {
        for result in results {
            let error = result.as_ref().unwrap_err();
            let reply = error.error.broker_reply().unwrap().unwrap();
            assert_eq!(reply.target, ReplyTarget::Topic(error.resource.clone()));
            assert_eq!(reply.peer, peer.address);
            assert_eq!(reply.code, if error.resource == "one" { 7 } else { 30000 });
            if reply.api_key == 20 {
                assert_eq!(reply.explanation, None);
            } else {
                assert_eq!(reply.explanation.as_deref(), Some(" actual\0explanation "));
            }
            if reply.api_key == 19 || reply.api_key == 37 {
                assert_eq!(
                    error.error.code().raw_code(),
                    if error.resource == "one" { 0 } else { 30000 }
                );
            }
        }
    }
    let described = admin
        .describe_configs(
            &[
                ResourceSpecifier::Topic("one"),
                ResourceSpecifier::Topic("two"),
            ],
            &opts,
        )
        .await
        .unwrap();
    let altered = admin
        .alter_configs(
            &[
                AlterConfig::new(ResourceSpecifier::Topic("one")),
                AlterConfig::new(ResourceSpecifier::Topic("two")),
            ],
            &opts,
        )
        .await
        .unwrap();
    for result in &described {
        let error = result.as_ref().unwrap_err();
        assert!(error.resource.entries.is_empty());
        assert_eq!(error.error.broker_reply().unwrap().unwrap().code, 29);
    }
    for result in &altered {
        assert_eq!(result.as_ref().unwrap_err().error.code().raw_code(), 29);
    }
    let group = admin
        .delete_groups(&["g"], &opts)
        .await
        .unwrap()
        .pop()
        .unwrap()
        .unwrap_err();
    assert_eq!(group.resource, "g");
    assert_eq!(
        group.error.broker_reply().unwrap().unwrap().target,
        ReplyTarget::Group("g".into())
    );
    let mut parts = TopicPartitionList::new();
    parts
        .add_partition_offset("t", 0, Offset::Offset(1))
        .unwrap();
    let records = admin.delete_records(&parts, &opts).await.unwrap();
    let copy = records.clone();
    drop(records);
    drop(admin);
    assert_eq!(copy.elements()[0].broker_reply().unwrap().unwrap().code, 29);
    // All owned reply strings remain valid after NativeEvent/result destruction.
    assert_eq!(
        created[1].as_ref().unwrap_err().error.code(),
        RDKafkaErrorCode::UnknownCode(30000)
    );
    assert_eq!(
        created[1].as_ref().unwrap_err().error.code().to_string(),
        unsafe {
            std::ffi::CStr::from_ptr(rdkafka::bindings::rd_kafka_err2str(
                rdkafka::types::RDKafkaRespErr(30000),
            ))
            .to_string_lossy()
        }
    );
}

#[test]
fn pending_commit_keeps_empty_polls_and_its_actual_keyed_answer() {
    let (received, requests) = std::sync::mpsc::channel();
    let release = Arc::new((Mutex::new(0usize), std::sync::Condvar::new()));
    let count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let peer = Peer::new({
        let release = release.clone();
        let count = count.clone();
        move |api, _, _, out| {
            assert_eq!(api, 8);
            let request = count.fetch_add(1, Ordering::SeqCst) + 1;
            received.send(request).unwrap();
            let (lock, wake) = &*release;
            let _released = wake
                .wait_while(lock.lock().unwrap(), |n| *n < request)
                .unwrap();
            i32v(out, 1);
            string(out, "t");
            i32v(out, 2);
            // Reverse the requested order. The last failed partition determines
            // the independent overall native status when all entries failed.
            for (partition, code) in [(1, 30000), (0, 29)] {
                i32v(out, partition);
                i16v(
                    out,
                    match request {
                        1 => code,
                        3 if partition == 1 => 30000,
                        _ => 0,
                    },
                );
            }
        }
    });
    let consumer: Arc<BaseConsumer> = Arc::new(peer.config().create().unwrap());
    let weak = Arc::downgrade(&consumer);
    consumer.fetch_metadata(None, WAIT).unwrap();
    let mut input = TopicPartitionList::new();
    for partition in 0..2 {
        input
            .add_partition_offset("t", partition, Offset::Offset(41 + i64::from(partition)))
            .unwrap();
    }
    for request in 1..=2 {
        let mut pending = consumer.start_commit(&input).unwrap();
        assert!(pending.poll(Duration::ZERO).is_none());
        assert_eq!(requests.recv_timeout(WAIT).unwrap(), request);
        assert!(pending.poll(Duration::ZERO).is_none());
        *release.0.lock().unwrap() = request;
        release.1.notify_all();
        let answer = pending
            .poll(WAIT)
            .expect("the held native response completed");
        // poll has destroyed the source NativeEvent before these inspections.
        assert_eq!(answer.partitions.count(), 2);
        if request == 1 {
            assert_eq!(
                answer.error.as_ref().unwrap().rdkafka_error_code(),
                Some(RDKafkaErrorCode::TopicAuthorizationFailed)
            );
        } else {
            assert!(answer.error.is_none());
        }
        for part in answer.partitions.elements() {
            let code = if request == 2 {
                0
            } else if part.partition() == 1 {
                30000
            } else {
                29
            };
            assert_eq!(part.topic(), "t");
            assert_eq!(
                part.offset(),
                Offset::Offset(41 + i64::from(part.partition()))
            );
            if code != 0 {
                assert_eq!(part.broker_reply().unwrap().unwrap().code, code);
            }
            assert_eq!(
                part.error()
                    .err()
                    .and_then(|error| error.rdkafka_error_code())
                    .map(|code| code.raw_code())
                    .unwrap_or(0),
                i32::from(code)
            );
        }
        assert!(pending.poll(Duration::ZERO).is_none());
        assert_eq!(count.load(Ordering::SeqCst), request);
    }
    let pending = consumer.start_commit(&input).unwrap();
    assert_eq!(requests.recv_timeout(WAIT).unwrap(), 3);
    drop(consumer);
    assert!(weak.upgrade().is_some(), "pending pins its consumer");
    *release.0.lock().unwrap() = 3;
    release.1.notify_all();
    let mut pending = pending;
    let partial = pending.poll(WAIT).unwrap();
    assert_eq!(
        partial.error.as_ref().unwrap().rdkafka_error_code(),
        Some(RDKafkaErrorCode::UnknownCode(30000))
    );
    // librdkafka propagates a nonzero overall error to entries with no
    // explicit error; retain that native status without inventing wire success.
    assert_eq!(
        partial
            .partitions
            .find_partition("t", 0)
            .unwrap()
            .error()
            .unwrap_err()
            .rdkafka_error_code(),
        Some(RDKafkaErrorCode::UnknownCode(30000))
    );
    assert_eq!(
        partial
            .partitions
            .find_partition("t", 1)
            .unwrap()
            .broker_reply()
            .unwrap()
            .unwrap()
            .code,
        30000
    );
    drop(pending);
    assert!(weak.upgrade().is_none());
    assert_eq!(count.load(Ordering::SeqCst), 3);
}

#[test]
fn kafka_partial_offsets_survive_native_error() {
    let local: BaseConsumer = ClientConfig::new().create().unwrap();
    let mut unanswered = TopicPartitionList::new();
    unanswered
        .add_partition_offset("t", 0, Offset::Offset(999999))
        .unwrap();
    let absent = local.committed_offsets_with_outcome(unanswered, WAIT);
    assert!(absent.error.is_some());
    assert_eq!(absent.partitions.elements()[0].offset(), Offset::Invalid);
    drop(local);

    let peer = Peer::new(|api, _, _, out| match api {
        9 => {
            i32v(out, 1);
            string(out, "t");
            i32v(out, 2);
            for (part, offset, code) in [(0, 41, 0), (1, -1, 29)] {
                i32v(out, part);
                i64v(out, offset);
                i16v(out, -1);
                i16v(out, code);
            }
            i16v(out, 30); // terminal overall group error after decoded entries
        }
        2 => {
            i32v(out, 1);
            string(out, "t");
            i32v(out, 2);
            for (part, offset, code) in [(0, 41, 0), (1, -1, 29)] {
                i32v(out, part);
                i16v(out, code);
                i64v(out, if part == 0 { 0 } else { -1 });
                i64v(out, offset);
            }
        }
        8 => {
            i32v(out, 1);
            string(out, "t");
            i32v(out, 2);
            for part in 0..2 {
                i32v(out, part);
                i16v(out, 29);
            }
        }
        _ => panic!("unexpected API {api}"),
    });
    let consumer: Arc<BaseConsumer> = Arc::new(
        peer.config()
            .set("isolation.level", "read_uncommitted")
            .create()
            .unwrap(),
    );
    consumer.fetch_metadata(None, WAIT).unwrap();
    let mut input = TopicPartitionList::new();
    for partition in 0..3 {
        input
            .add_partition_offset("t", partition, Offset::Offset(999999))
            .unwrap();
    }
    let committed = consumer.committed_offsets_with_outcome(input.clone(), WAIT);
    assert!(committed.error.is_some());
    assert_eq!(
        committed.partitions.elements()[0].offset(),
        Offset::Offset(41)
    );
    assert_eq!(
        committed.partitions.elements()[1]
            .broker_reply()
            .unwrap()
            .unwrap()
            .code,
        29
    );
    let offsets = consumer
        .client()
        .offsets_for_times_with_outcome(input.clone(), WAIT);
    assert!(offsets.error.is_some());
    assert_eq!(
        offsets.partitions.elements()[0].offset(),
        Offset::Offset(41)
    );
    assert_eq!(
        offsets.partitions.elements()[1]
            .broker_reply()
            .unwrap()
            .unwrap()
            .code,
        29
    );
    assert_eq!(committed.partitions.elements()[2].offset(), Offset::Invalid);
    assert_eq!(offsets.partitions.elements()[2].offset(), Offset::Invalid);
    let copied = offsets.partitions.clone();
    let rows = copied.elements();
    assert_eq!(rows[0].list_offsets_timestamp(), Some(0));
    assert_eq!(rows[1].list_offsets_timestamp(), None);
    assert_eq!(rows[2].list_offsets_timestamp(), None);
    assert_eq!(committed.partitions.elements()[0].list_offsets_timestamp(), None);
    let mut committing = TopicPartitionList::new();
    for partition in 0..2 {
        committing
            .add_partition_offset("t", partition, Offset::Offset(1))
            .unwrap();
    }
    let commit = consumer
        .start_commit(&committing)
        .unwrap()
        .poll(WAIT)
        .expect("the commit answered");
    assert!(commit.error.is_some());
    assert_eq!(commit.partitions.count(), 2);
    assert!(commit.partitions.elements()[..2].iter().all(|p| p
        .broker_reply()
        .unwrap()
        .unwrap()
        .code
        == 29));
}

#[test]
fn kafka_fetch_error_keeps_its_reply() {
    use rdkafka::{
        mocking::MockCluster,
        types::{RDKafkaApiKey, RDKafkaRespErr},
    };
    for (split, version, code) in [(false, 4, 29), (true, 4, 29), (false, 12, 31)] {
        let cluster = MockCluster::new(1).unwrap();
        cluster.create_topic("t", 1, 1).unwrap();
        cluster
            .apiversion(RDKafkaApiKey::Fetch, Some(version), Some(version))
            .unwrap();
        let consumer: Arc<BaseConsumer> = Arc::new(
            ClientConfig::new()
                .set("bootstrap.servers", cluster.bootstrap_servers())
                .set("group.id", "fetch-reply")
                .set("enable.auto.commit", "false")
                .create()
                .unwrap(),
        );
        consumer.fetch_metadata(None, WAIT).unwrap();
        cluster.broker_down(1).unwrap();
        let mut parts = TopicPartitionList::new();
        parts
            .add_partition_offset("t", 0, Offset::Offset(0))
            .unwrap();
        consumer.assign(&parts).unwrap();
        let queue = split.then(|| consumer.split_partition_queue("t", 0).unwrap());
        cluster.request_errors(RDKafkaApiKey::Fetch, &[RDKafkaRespErr(code)]);
        cluster.broker_up(1).unwrap();
        let deadline = std::time::Instant::now() + WAIT;
        let error = loop {
            assert!(
                std::time::Instant::now() < deadline,
                "Fetch error did not arrive"
            );
            let event = match &queue {
                Some(queue) => {
                    queue.poll(deadline.saturating_duration_since(std::time::Instant::now()))
                }
                None => {
                    consumer.poll(deadline.saturating_duration_since(std::time::Instant::now()))
                }
            };
            if let Some(Err(error)) = event {
                if error.broker_reply().unwrap().is_some() {
                    break error;
                }
            }
        };
        drop(queue);
        drop(consumer);
        let reply = error.broker_reply().unwrap().unwrap();
        assert_eq!(i32::from(reply.code), code);
        assert_eq!(reply.api_key, 1);
        assert_eq!(
            reply.target,
            if version >= 7 {
                ReplyTarget::Request
            } else {
                ReplyTarget::Partition {
                    topic: "t".into(),
                    partition: 0,
                }
            }
        );
        assert!(cluster.bootstrap_servers().contains(&reply.peer));
    }
}

#[test]
fn kafka_group_list_exports_completed_groups_only() {
    for member_tail in [false, true] {
        let peer = Peer::new(move |api, _, _, out| match api {
            16 => {
                i16v(out, 0);
                i32v(out, 1);
                string(out, "complete");
                string(out, "consumer");
            }
            15 => {
                i32v(out, 2);
                let header = |out: &mut Vec<u8>, name, count| {
                    i16v(out, if name == "complete" { 29 } else { 0 });
                    string(out, name);
                    string(out, "Stable");
                    string(out, "consumer");
                    string(out, "range");
                    i32v(out, count);
                };
                let member = |out: &mut Vec<u8>| {
                    string(out, "m");
                    string(out, "c");
                    string(out, "h");
                    i32v(out, 0);
                    i32v(out, 0);
                };
                header(out, "complete", 1);
                member(out);
                header(out, "unfinished", if member_tail { 2 } else { 100001 });
                if member_tail {
                    member(out);
                    string(out, "truncated");
                }
            }
            _ => panic!("unexpected API {api}"),
        });
        let consumer: BaseConsumer = peer.config().create().unwrap();
        consumer.fetch_metadata(None, WAIT).unwrap();
        let outcome = consumer
            .client()
            .fetch_group_list_with_outcome(None, WAIT)
            .unwrap();
        assert!(outcome.error.is_some());
        assert_eq!(outcome.broker_errors.len(), 1);
        let groups = outcome.groups.as_ref().unwrap().groups();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].name(), "complete");
        assert_eq!(groups[0].members().len(), 1);
        assert_eq!(groups[0].members()[0].client_id(), "c");
        assert_eq!(
            groups[0].broker().port,
            peer.address
                .rsplit(':')
                .next()
                .unwrap()
                .parse::<i32>()
                .unwrap()
        );
        let error = groups[0].error().unwrap();
        drop(outcome);
        drop(consumer);
        assert_eq!(
            error.broker_reply().unwrap().unwrap().target,
            ReplyTarget::Group("complete".into())
        );
        assert_eq!(error.broker_reply().unwrap().unwrap().code, 29);
    }
}

#[test]
fn reply_facts_outlive_transaction_and_fatal_owners() {
    use rdkafka::{
        mocking::MockCluster,
        producer::{BaseProducer, Producer},
        types::{RDKafkaApiKey, RDKafkaRespErr},
    };
    let cluster = MockCluster::new(1).unwrap();
    cluster.request_errors(RDKafkaApiKey::InitProducerId, &[RDKafkaRespErr(53)]);
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("transactional.id", "reply-fatal")
        .create()
        .unwrap();
    let transaction = producer.init_transactions(WAIT).unwrap_err();
    let fatal = producer.client().fatal_error_details().unwrap();
    let copy = fatal.clone();
    unsafe {
        rdkafka::bindings::rd_kafka_test_fatal_error(
            producer.client().native_ptr(),
            RDKafkaRespErr(100),
            c"later native failure".as_ptr(),
        );
    }
    assert_eq!(
        producer
            .client()
            .fatal_error_details()
            .unwrap()
            .broker_reply()
            .unwrap(),
        copy.broker_reply().unwrap()
    );
    drop(fatal);
    drop(producer);
    assert!(copy.is_fatal());
    assert_eq!(copy.code().raw_code(), 53);
    assert_eq!(copy.broker_reply().unwrap().unwrap().api_key, 22);
    assert_eq!(
        transaction.broker_reply().unwrap(),
        copy.broker_reply().unwrap()
    );
    assert_eq!(copy.broker_reply().unwrap().unwrap().code, 53);
}

#[test]
fn kafka_group_list_keeps_each_broker_error() {
    let brokers = Arc::new(Mutex::new(Vec::new()));
    let first = Peer::with_brokers(Some(brokers.clone()), |api, _, _, out| {
        assert_eq!(api, 16);
        i16v(out, 31);
        i32v(out, 0);
    });
    let second = Peer::with_brokers(Some(brokers.clone()), |api, _, _, out| {
        assert_eq!(api, 16);
        i16v(out, 30);
        i32v(out, 0);
    });
    *brokers.lock().unwrap() = vec![
        (
            1,
            first.address.rsplit(':').next().unwrap().parse().unwrap(),
        ),
        (
            2,
            second.address.rsplit(':').next().unwrap().parse().unwrap(),
        ),
    ];
    let consumer: BaseConsumer = first.config().create().unwrap();
    consumer.fetch_metadata(None, WAIT).unwrap();
    let outcome = consumer
        .client()
        .fetch_group_list_with_outcome(None, WAIT)
        .unwrap();
    assert!(outcome.groups.as_ref().unwrap().groups().is_empty());
    assert_eq!(outcome.broker_errors.len(), 2);
    drop(consumer);
    for (id, code, peer) in [(1, 31, &first.address), (2, 30, &second.address)] {
        let error = outcome
            .broker_errors
            .iter()
            .find(|error| error.broker_id == id)
            .unwrap();
        assert_eq!(&error.peer, peer);
        assert_eq!(error.api_key, 16);
        assert_eq!(error.error.broker_reply().unwrap().unwrap().code, code);
        assert_eq!(error.error.broker_reply().unwrap().unwrap().broker_id, id);
    }
}

#[test]
fn kafka_group_list_rejects_null_id_before_describe() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let requests = seen.clone();
    let peer = Peer::new(move |api, _, _, out| {
        requests.lock().unwrap().push(api);
        if api == 16 {
            i16v(out, 0);
            i32v(out, 2);
            string(out, "valid");
            string(out, "consumer");
            i16v(out, -1);
            string(out, "consumer");
        } else {
            i32v(out, 0);
        }
    });
    let consumer: BaseConsumer = peer.config().create().unwrap();
    consumer.fetch_metadata(None, WAIT).unwrap();
    let result = consumer
        .client()
        .fetch_group_list_with_outcome(None, WAIT)
        .unwrap();
    assert_eq!(*seen.lock().unwrap(), [16]);
    assert_eq!(result.broker_errors.len(), 1);
    let error = &result.broker_errors[0];
    assert_eq!(error.peer, peer.address);
    assert_eq!(error.api_key, 16);
    assert_eq!(
        error.error.rdkafka_error_code(),
        Some(RDKafkaErrorCode::BadMessage)
    );
}

#[test]
fn kafka_group_list_uses_the_complete_listed_id_and_member_text() {
    let peer = Peer::new(|api, version, request, out| {
        assert_eq!(version, 0);
        let names = ["east", "east\0one"];
        match api {
            16 => {
                i16v(out, 0);
                i32v(out, 2);
                for name in names {
                    string(out, name);
                    string(out, "consumer");
                }
            }
            15 => {
                let client_len = u16::from_be_bytes(request[8..10].try_into().unwrap());
                let mut body = &request[10 + usize::from(client_len)..];
                assert_eq!(&body[..4], &2i32.to_be_bytes());
                body = &body[4..];
                let mut targets = Vec::new();
                for _ in 0..2 {
                    let n = u16::from_be_bytes(body[..2].try_into().unwrap()) as usize;
                    targets.push(std::str::from_utf8(&body[2..2 + n]).unwrap());
                    body = &body[2 + n..];
                }
                targets.sort_unstable();
                assert_eq!(targets, names);
                i32v(out, 2);
                for name in names {
                    i16v(out, 0);
                    for text in [name, "Stable", "consumer", "range"] {
                        string(out, text);
                    }
                    i32v(out, 1);
                    for prefix in ["member", "client", "host"] {
                        string(out, &format!("{prefix}\0{name}"));
                    }
                    i32v(out, 0);
                    i32v(out, 0);
                }
            }
            _ => panic!("unexpected API {api}"),
        }
    });
    let consumer: BaseConsumer = peer.config().create().unwrap();
    consumer.fetch_metadata(None, WAIT).unwrap();
    let result = consumer
        .client()
        .fetch_group_list_with_outcome(None, WAIT)
        .unwrap();
    assert!(result.error.is_none() && result.broker_errors.is_empty());
    let groups = result.groups.unwrap();
    assert_eq!(groups.groups().len(), 2);
    for (group, name) in groups.groups().iter().zip(["east", "east\0one"]) {
        assert_eq!(group.try_name().unwrap(), name);
        let member = &group.members()[0];
        assert_eq!(member.try_id().unwrap(), format!("member\0{name}"));
        assert_eq!(member.try_client_id().unwrap(), format!("client\0{name}"));
        assert_eq!(member.try_client_host().unwrap(), format!("host\0{name}"));
    }
}

#[test]
fn kafka_flexible_authentication() {
    let authenticated = Arc::new(AtomicBool::new(false));
    let observed = authenticated.clone();
    let peer = Peer::new(move |api, version, request, out| match api {
        17 => {
            assert_eq!(version, 1);
            i16v(out, 0);
            i32v(out, 1);
            string(out, "PLAIN");
        }
        36 => {
            assert_eq!(version, 2);
            let start = 10 + u16::from_be_bytes(request[8..10].try_into().unwrap()) as usize;
            assert_eq!(&request[start..], b"\0\x05\0u\0p\0");
            out.extend_from_slice(&[0, 0, 0, 0, 1]);
            out.extend_from_slice(&0_i64.to_be_bytes());
            out.push(0);
            observed.store(true, Ordering::Release);
        }
        _ => panic!("unexpected API {api}"),
    });
    use rdkafka::sasl::{Error, Exchange, Provider, Step};
    struct Plain;
    impl Exchange for Plain {
        fn step(&mut self, challenge: Option<&[u8]>) -> Result<Step, Error> {
            assert!(challenge.is_none());
            Ok(Step {
                response: b"\0u\0p".to_vec().into(),
                complete: true,
            })
        }
    }
    struct Auth(Provider);
    impl rdkafka::client::ClientContext for Auth {
        fn supplied_sasl(&self) -> Option<&Provider> {
            Some(&self.0)
        }
    }
    let admin: AdminClient<Auth> = peer
        .config()
        .set("security.protocol", "sasl_plaintext")
        .set("sasl.mechanisms", "PLAIN")
        .create_with_context(Auth(Provider(Box::new(|_| Ok(Box::new(Plain))))))
        .unwrap();
    admin.inner().fetch_metadata(None, WAIT).unwrap();
    assert!(authenticated.load(Ordering::Acquire));
}

#[tokio::test]
async fn admin_counted_configs_and_broker_defaults() {
    use rdkafka::admin::OwnedResourceSpecifier;
    let peer = Peer::new(|api, _, request, out| {
        let start = 10 + u16::from_be_bytes(request[8..10].try_into().unwrap()) as usize;
        let body = &request[start..];
        match api {
            19 => {
                assert_eq!(
                    &body[21..body.len() - 5],
                    b"\0\x03a\0b\0\x03x\0y\0\x01k\xff\xff"
                );
                i32v(out, 1);
                string(out, "t");
                i16v(out, 0);
                i16v(out, -1);
            }
            33 => {
                assert_eq!(
                    &body[4..body.len() - 1],
                    b"\x04\0\0\0\0\0\x01\0\x03a\0b\xff\xff"
                );
                i32v(out, 0);
                i32v(out, 1);
                i16v(out, 0);
                i16v(out, -1);
                out.push(4);
                string(out, "");
            }
            _ => panic!("unexpected API {api}"),
        }
    });
    let admin: AdminClient<DefaultClientContext> = peer.config().create().unwrap();
    let opts = AdminOptions::new().request_timeout(Some(WAIT));
    let topic = NewTopic::new("t", 1, TopicReplication::Fixed(1))
        .set("a\0b", "x\0y")
        .set_nullable("k", None);
    assert!(admin.create_topics(&[topic], &opts).await.unwrap()[0].is_ok());
    let resource = AlterConfig::new(ResourceSpecifier::BrokerDefault).set_nullable("a\0b", None);
    let results = admin.alter_configs(&[resource], &opts).await.unwrap();
    assert_eq!(
        results[0].as_ref().unwrap(),
        &OwnedResourceSpecifier::BrokerDefault
    );
}

#[tokio::test]
async fn describe_configs_preserves_counted_entries() {
    let peer = Peer::new(|api, _, _, out| {
        assert_eq!(api, 32);
        i32v(out, 0);
        i32v(out, 1);
        i16v(out, 0);
        i16v(out, -1);
        out.push(2);
        string(out, "t");
        i32v(out, 3);
        for (key, value) in [("a\0b", Some("east\0one")), ("a\0c", Some("")), ("a", None)] {
            string(out, key);
            if let Some(value) = value {
                string(out, value);
            } else {
                i16v(out, -1);
            }
            out.extend_from_slice(&[0, 0, 0]);
        }
    });
    let admin: AdminClient<DefaultClientContext> = peer.config().create().unwrap();
    let opts = AdminOptions::new().request_timeout(Some(WAIT));
    let rows = admin
        .describe_configs(&[ResourceSpecifier::Topic("t")], &opts)
        .await
        .unwrap();
    let entries = &rows[0].as_ref().unwrap().entries;
    assert_eq!(
        entries
            .iter()
            .map(|e| (e.name.as_str(), e.value.as_deref()))
            .collect::<Vec<_>>(),
        [("a\0b", Some("east\0one")), ("a\0c", Some("")), ("a", None)]
    );
}

#[tokio::test]
async fn admin_default_requires_an_empty_reply_name() {
    use rdkafka::admin::OwnedResourceSpecifier;
    for (name, code) in [(None, 0), (Some("\0other"), 0), (Some(""), 31)] {
        let peer = Peer::new(move |api, _, _, out| {
            assert_eq!(api, 33);
            i32v(out, 0);
            i32v(out, 1);
            i16v(out, code);
            i16v(out, -1);
            out.push(4);
            match name {
                Some(name) => string(out, name),
                None => i16v(out, -1),
            }
        });
        let admin: AdminClient<DefaultClientContext> = peer.config().create().unwrap();
        let opts = AdminOptions::new().request_timeout(Some(WAIT));
        let resource = AlterConfig::new(ResourceSpecifier::BrokerDefault).set("k", "v");
        let result = admin.alter_configs(&[resource], &opts).await;
        if name == Some("") {
            let error = result.unwrap().pop().unwrap().unwrap_err();
            assert_eq!(error.resource, OwnedResourceSpecifier::BrokerDefault);
            assert_eq!(error.error.broker_reply().unwrap().unwrap().code, 31);
        } else {
            assert_eq!(
                result.unwrap_err().rdkafka_error_code(),
                Some(RDKafkaErrorCode::BadMessage)
            );
        }
    }
}

#[test]
fn joined_offsets_require_txn_offset_commit_v3() {
    use rdkafka::producer::{BaseProducer, Producer};
    for max in [2, 3] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let requests = seen.clone();
        let peer = Peer::with_transaction_version(
            None,
            Some(max),
            move |api, version, req, out| match api {
                11 => {
                    i16v(out, 0);
                    i32v(out, 5);
                    string(out, "range");
                    string(out, "leader");
                    string(out, "member");
                    i32v(out, 0);
                }
                14 => {
                    let mut assignment = Vec::new();
                    i16v(&mut assignment, 0);
                    i32v(&mut assignment, 1);
                    string(&mut assignment, "t");
                    i32v(&mut assignment, 1);
                    i32v(&mut assignment, 0);
                    i32v(&mut assignment, 0);
                    i16v(out, 0);
                    i32v(out, assignment.len() as i32);
                    out.extend(assignment);
                }
                12 | 13 => i16v(out, 0),
                9 => {
                    i32v(out, 1);
                    string(out, "t");
                    i32v(out, 1);
                    i32v(out, 0);
                    i64v(out, 0);
                    i16v(out, -1);
                    i16v(out, 0);
                    i16v(out, 0);
                }
                1 => {
                    i32v(out, 1);
                    string(out, "t");
                    i32v(out, 1);
                    i32v(out, 0);
                    i16v(out, 0);
                    i64v(out, 0);
                    i32v(out, 0);
                }
                22 => {
                    i32v(out, 0);
                    i16v(out, 0);
                    i64v(out, 7);
                    i16v(out, 0);
                }
                25 | 26 => {
                    requests.lock().unwrap().push(api);
                    i32v(out, 0);
                    i16v(out, 0);
                }
                28 => {
                    requests.lock().unwrap().push(api);
                    assert_eq!(version, 3);
                    let start = 10 + u16::from_be_bytes(req[8..10].try_into().unwrap()) as usize;
                    let body = &req[start..];
                    assert!(body.starts_with(b"\0\x03tx\x02g"));
                    assert_eq!(&body[16..28], b"\0\0\0\x05\x07member\0");
                    out.push(0);
                    i32v(out, 0);
                    out.extend_from_slice(b"\x02\x02t\x02");
                    i32v(out, 0);
                    i16v(out, 0);
                    out.extend([0, 0, 0]);
                }
                _ => panic!("unexpected api {api}"),
            },
        );
        let consumer: BaseConsumer = peer
            .config()
            .set("partition.assignment.strategy", "range")
            .create()
            .unwrap();
        consumer.subscribe(&["t"]).unwrap();
        let deadline = std::time::Instant::now() + WAIT;
        while consumer.assignment().unwrap().count() == 0 {
            assert!(std::time::Instant::now() < deadline);
            consumer.poll(Duration::from_millis(50));
        }
        let producer: BaseProducer = peer
            .config()
            .set("transactional.id", "tx")
            .create()
            .unwrap();
        producer.init_transactions(WAIT).unwrap();
        producer.begin_transaction().unwrap();
        let mut offsets = TopicPartitionList::new();
        offsets
            .add_partition_offset("t", 0, Offset::Offset(1))
            .unwrap();
        let result = producer.send_offsets_to_transaction(
            &offsets,
            &consumer.group_metadata().unwrap(),
            WAIT,
        );
        if max == 2 {
            let err = result.unwrap_err();
            assert_eq!(
                err.rdkafka_error_code(),
                Some(RDKafkaErrorCode::UnsupportedFeature)
            );
            assert!(
                matches!(err,rdkafka::error::KafkaError::Transaction(ref e) if e.txn_requires_abort())
            );
            producer.abort_transaction(WAIT).unwrap();
            assert_eq!(*seen.lock().unwrap(), [25, 26]);
        } else {
            result.unwrap();
            producer.commit_transaction(WAIT).unwrap();
            assert_eq!(*seen.lock().unwrap(), [25, 28, 26]);
        }
    }
}

#[test]
fn oversized_response_owns_only_the_matching_request_header() {
    for known in [false, true] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            stream.set_read_timeout(Some(WAIT)).unwrap();
            let mut request = [0; 12];
            stream.read_exact(&mut request).unwrap();
            let key = i16::from_be_bytes(request[4..6].try_into().unwrap());
            let version = i16::from_be_bytes(request[6..8].try_into().unwrap());
            let id = i32::from_be_bytes(request[8..].try_into().unwrap()) ^ i32::from(!known);
            stream.write_all(&i32::MAX.to_be_bytes()).unwrap();
            stream.write_all(&id.to_be_bytes()).unwrap();
            let mut sink = [0; 256];
            while matches!(stream.read(&mut sink), Ok(n) if n > 0) {}
            (id, known.then_some((key, version)))
        });
        let consumer: BaseConsumer = ClientConfig::new()
            .set("bootstrap.servers", &address)
            .set("receive.message.max.bytes", "100000000")
            .create()
            .unwrap();
        let deadline = std::time::Instant::now() + WAIT;
        let frame = loop {
            assert!(std::time::Instant::now() < deadline);
            if let Some(Err(rdkafka::error::KafkaError::ResponseFrame(frame))) =
                consumer.poll(Duration::from_millis(100))
            {
                break frame;
            }
        };
        drop(consumer);
        assert_eq!((frame.correlation_id, frame.api), server.join().unwrap());
        assert_eq!(frame.peer, address);
        assert_eq!(frame.maximum, 100_000_000);
        assert_eq!(frame.size, i32::MAX as u32);
    }
}

#[test]
fn legacy_produce_format_is_attached_only_to_the_refused_record() {
    use rdkafka::{
        message::{Header, OwnedHeaders, ProduceFormat},
        mocking::MockCluster,
        producer::{BaseProducer, BaseRecord, DeliveryResult, Producer, ProducerContext},
        types::RDKafkaApiKey,
        ClientContext,
    };
    type Row = (usize, Option<RDKafkaErrorCode>, Option<ProduceFormat>);
    struct Reports(Mutex<Vec<Row>>);
    impl ClientContext for Reports {}
    impl ProducerContext for Reports {
        type DeliveryOpaque = usize;

        fn delivery(&self, result: &DeliveryResult<'_>, id: usize) {
            let (code, msg) = match result {
                Ok(msg) => (None, msg),
                Err((err, msg)) => (err.rdkafka_error_code(), msg),
            };
            self.0
                .lock()
                .unwrap()
                .push((id, code, msg.refused_produce_format()));
        }
    }
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("t", 1, 1).unwrap();
    for api in [RDKafkaApiKey::Produce, RDKafkaApiKey::Fetch] {
        cluster.apiversion(api, Some(0), Some(1)).unwrap();
    }
    let producer: BaseProducer<Reports> = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .create_with_context(Reports(Mutex::default()))
        .unwrap();
    for id in 1..=3 {
        let mut row = BaseRecord::<(), str, usize>::with_opaque_to("t", id)
            .partition(0)
            .payload("v");
        let mut headers = OwnedHeaders::new();
        if id == 2 {
            headers = headers.insert(Header {
                key: "h",
                value: None::<&str>,
            });
            row = row.timestamp(0);
        }
        producer
            .send(row.headers(headers))
            .map_err(|(e, _)| e)
            .unwrap();
    }
    producer.flush(WAIT).unwrap();
    let mut rows = producer.context().0.lock().unwrap();
    rows.sort_by_key(|row| row.0);
    assert_eq!(
        *rows,
        vec![
            (1, None, None),
            (
                2,
                Some(RDKafkaErrorCode::UnsupportedFeature),
                Some(ProduceFormat {
                    broker_id: Some(1),
                    api_version: 1,
                    magic: 0,
                    missing_headers: true,
                    missing_timestamp: true,
                })
            ),
            (3, None, None),
        ]
    );
}

#[test]
fn producer_size_refusal_is_local_to_one_call() {
    use rdkafka::{
        error::KafkaError,
        mocking::MockCluster,
        producer::{BaseProducer, BaseRecord, Producer},
    };
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("t", 1, 1).unwrap();
    let producer: BaseProducer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("message.max.bytes", "1000")
        .create()
        .unwrap();
    let payload = [0u8; 965];
    let row = BaseRecord::<(), [u8]>::to("t").payload(&payload);
    let (error, row) = producer.send_with_size(row).unwrap_err();
    assert_eq!(
        error,
        KafkaError::ProduceLimit {
            maximum: 1000,
            observed: 1001
        }
    );
    assert!(!error.to_string().contains("Broker:"));
    assert_eq!(
        producer.send(row).unwrap_err().0,
        KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge)
    );
    assert_eq!(producer.in_flight_count(), 0);
    producer
        .send_with_size(BaseRecord::<(), [u8]>::to("t").payload(&payload[..964]))
        .map_err(|(e, _)| e)
        .unwrap();
    producer.flush(WAIT).unwrap();
}

#[test]
fn list_offsets_preserves_unsent_selectors_only_for_the_refused_call() {
    use rdkafka::{mocking::MockCluster, types::RDKafkaApiKey};
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("t", 2, 1).unwrap();
    cluster.apiversion(RDKafkaApiKey::ListOffsets, Some(0), Some(1)).unwrap();
    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", cluster.bootstrap_servers())
        .set("group.id", "lookups")
        .set("isolation.level", "read_uncommitted")
        .create().unwrap();
    let mut input = TopicPartitionList::new();
    input.add_partition("t", 0).set_max_timestamp_selector();
    input.add_partition_offset("t", 1, Offset::End).unwrap();
    let outcome = consumer.client().offsets_for_times_with_outcome(input, WAIT);
    assert_eq!(outcome.error.unwrap().rdkafka_error_code(), Some(RDKafkaErrorCode::UnsupportedFeature));
    let copy = outcome.partitions.clone();
    drop(outcome.partitions);
    for p in copy.elements() {
        let refusal = p.list_offsets_refusal().unwrap();
        assert_eq!(refusal.selector, if p.partition() == 0 { -3 } else { -1 });
        assert_eq!(refusal.required_version, 7);
        assert_eq!(refusal.available_version, Some(1));
        assert_eq!(refusal.broker_id, 1);
        assert!(!refusal.read_committed);
        assert_eq!(p.offset(), Offset::Invalid);
        assert!(p.broker_reply().unwrap().is_none());
        assert!(p.list_offsets_timestamp().is_none());
    }
    for mut p in copy.elements() {
        p.set_offset(Offset::End).unwrap();
    }
    let next = consumer.client().offsets_for_times_with_outcome(copy, WAIT);
    assert!(next.error.is_none(), "{:?}", next.error);
    for p in next.partitions.elements() {
        assert!(p.list_offsets_refusal().is_none());
        assert_eq!(p.offset(), Offset::Offset(0));
    }
}

#[test]
fn producer_queue_refusal_preserves_the_original_record_and_snapshot() {
    use rdkafka::{
        error::KafkaError,
        producer::{BaseProducer, BaseRecord, Producer, PurgeConfig},
    };
    let producer: BaseProducer = ClientConfig::new()
        .set("queue.buffering.max.kbytes", "1")
        .set("queue.buffering.max.messages", "1")
        .set("message.timeout.ms", "0")
        .create()
        .unwrap();
    let record = || BaseRecord::<(), [u8]>::to("t").payload(b"abc");
    producer.send(record()).map_err(|(e, _)| e).unwrap();
    let (error, original) = producer.send_with_size(record()).unwrap_err();
    assert_eq!(
        error,
        KafkaError::ProduceQueueFull {
            maximum_bytes: 1024,
            held_bytes: 3,
            requested_bytes: 3,
            maximum_messages: 1,
            held_messages: 1,
        }
    );
    assert_eq!(
        producer.send(original).unwrap_err().0,
        KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull)
    );
    producer.purge(PurgeConfig::default().queue().inflight());
    producer.flush(WAIT).unwrap();
    producer.send_with_size(record()).map_err(|(e, _)| e).unwrap();
    producer.purge(PurgeConfig::default().queue().inflight());
    producer.flush(WAIT).unwrap();
}

#[test]
fn producer_limit_includes_record_and_header_lengths() {
    use rdkafka::producer::message_max_bytes;
    assert_eq!(message_max_bytes(65_536, 128), 66_852);
    assert_eq!(message_max_bytes(usize::MAX, 128), 1_000_000_000);
}
