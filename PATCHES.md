# Controlled Runtime client

Base rust-rdkafka 0.40.0: `0dda397e` (tag `v0.40.0`). The patches were written
on 0.39.0 (`598ac4ba`) and moved onto 0.40.0 as one squashed commit; their
history stays reachable from `boundless`. Upstream deleted
`tests/test_admin.rs` in its TestContainers move. The change that followed
the admin result type went with it.

## Boundless #1797 · native 2.16.0

The `rdkafka-sys` gitlink selects XiiTang/librdkafka
`45bff3e05d8100f27641cad6be12d1d1f417e561`. Its LeaveGroup callback uses
the client for logging even when the broker is null. The direct regression
is in the native fork. The Rust client still reports local close completion.

The sys package is `4.11.0+2.16.0`. Keep the fork's runtime hooks and
open response-code representation. Common C struct fields match the
0.40.0 upstream bindings. Take the new native error names in both
conversion directions and move the end sentinel from 130 to 134. Code
130 now means STREAMS_INVALID_TOPOLOGY. The version test compares the
linked library to the binding constant.
On Windows x86-64, pool run `rt-cbc34631476d4a15a78f3a04272c36f9` passed
the build check, all 46 wrapper and sys library tests and strict Clippy
with cmake-build, tokio, ssl-vendored, libz-static and zstd.

## Runtime integration

`SuppliedTransport` provides bounded private TCP byte bridges and logical broker connect callbacks. It performs no Kafka parsing. Its resolver never resolves an external target; the embedding Runtime owns DNS, proxies, TLS, frozen credentials, target authorization and cancellation. Stable native broker-instance IDs distinguish a new broker from reconnection. Native codecs, compression, routing, producer/consumer groups, transactions and administration are unchanged except the documented native bounds.

The owner explicitly joins/destroys native clients. Supplied consumers omit implicit group leave/commit on Drop. Admin maintenance polls authentication/error events separately from operation queues. Delivery facts expose native persistence status. Configuration and OAuth FFI temporaries are erased, and rejected configuration values are redacted.

macOS arm64 evidence in IMAPipe: independent Kafka 4.3.1 five-codec, binary-header, manual-offset, two group-protocol, idempotence, commit/abort and transaction-offset tests; PLAIN, both SCRAM mechanisms and frozen OAuth; HTTP CONNECT with proxy-side DNS and rejected advertised broker target. Native gzip and Java Snappy expansion-bound tests pass. Library Clippy passes with no warnings. Other operating systems and arbitrary broker releases have not been asserted verified.

This fork does not add automatic credential refresh, arbitrary raw requests, a second Kafka engine or business exactly-once guarantees.

`ClientContext::authorize_sasl` admits every authentication start at the native
provider boundary, including same-socket reauthentication. A refusal or panic
crosses the FFI boundary only as a fixed failure code.
The library suite with cmake-build,tokio,ssl-vendored,libz-static,zstd passes 20
tests on macOS arm64. Boundless retains the frozen-expiry and owned-peer tests.

## Caller-owned SASL for every mechanism

A SASL client requires `ClientContext::supplied_sasl`: the companion librdkafka
fork selects only the caller-owned exchange, for whichever single mechanism
`sasl.mechanism` names (PLAIN, SCRAM, OAUTHBEARER, GSSAPI or any other the
caller implements). The native mechanism engines are unreachable, so the OAuth
token-refresh API (`ENABLE_REFRESH_OAUTH_TOKEN`, `generate_oauth_token`,
`OAuthToken` and the refresh event) is removed. `FutureProducerContext`
forwards `authorize_sasl` and `supplied_sasl` to the wrapped context.
Boundless runs PLAIN, both SCRAM mechanisms, OAUTHBEARER and an external
exchange against Kafka 4.3.1 through this path.

## Bounded commit (retired)

`Consumer::commit_within` and `BaseConsumer::commit_within_outcome` were
removed, with their mock test: Boundless commits through
`BaseConsumer::start_commit` (below), which keeps the eventual completion
that a bounded wait discarded. `kafka_partial_offsets_survive_native_error`
reads its per-partition commit replies through `start_commit`.

## Supplied-transport socket admission and per-half ownership (W17b)

`SuppliedTransport::new(maximum, admit, connect, failed)`. `admit` returns
`SocketPermits::new(listener, native, peer)`: three opaque guards the caller
reserves together before the pairing listener binds. The listener's guard is
dropped when the socket callback returns; the native half's when librdkafka's
close callback closes its descriptor; the peer's travels in
`TransportPeer<S>` into `connect` and the caller's pump (`try_map` converts the
stream and carries the guard; `stream_mut` borrows it) and is dropped after the
stream is destroyed, independently of the native half and of one direction's
EOF. Setup that fails drops every unused guard. `failed` receives the original
`io::Error` of every socket and connect failure, typed caller causes included,
before the FFI failure return, after bootstrap too. `maximum` still bounds
pairs awaiting handoff.

Before (`207cde1`, unchanged at `aab4bc93`, src/transport.rs:37-66, :69-82,
:84-107, :109-129) the pair existed before any caller admission, a socket
error became `-1` with no cause, every connect error became `ECONNREFUSED`,
and nothing outlived the handoff to account the peer still copying after the
native descriptor closed.

Regression: `transport::tests` (8 tests) cover refusal before socket creation
with the typed cause kept, rollback of all three guards with the original OS
error, the listener's guard returned at socket return so three slots suffice,
the peer's guard kept through native close and one-sided EOF until the pump
drops it, a connect cause after a successful handoff, a failed `try_map`
conversion releasing only the peer's guard with its typed cause kept, the
pending bound, stream-before-guard destruction, and panics in `admit`,
`connect` and `failed` contained with every owned guard returned. They do not
compile against the old two-argument constructor; on this branch
`cargo test --lib --no-default-features --features
cmake-build,tokio,ssl-vendored,libz-static,zstd transport::tests` passes all
eight on macOS arm64 (exit 0). Boundless's callers and error-event delivery
change with its W17b item.

W17b port validation on macOS arm64, consumer Rust 1.97.0: all eight
transport unit tests pass (exit 0), with cmake-build,tokio,ssl-vendored,
libz-static,zstd. Strict library/tests Clippy exits 101 in unchanged code:
two items-after-test-module diagnostics in client.rs/config.rs and seven
large-error closure diagnostics in tests/test_low_producers.rs. The port
changes neither file; no diagnostic names transport.rs and no lint is
suppressed. The native librdkafka gitlink remains 0bc88f8e.

## W17d: unread opaque reclamation

Upstream consumes each opaque in its delivery callback while the native event
still owns the record's copied payload/key/headers. Report events keep the shared
`Arc<NativeEvent>` ownership upstream also has. The former
`BorrowedMessage::keep_with_event` and `NativeEvent` keep list are removed: their
only caller was a Boundless record charge that Boundless no longer holds past
the native send (Boundless Kafka memory batch). The opaque returns at the
callback, as upstream.

Upstream BaseProducer Drop purges, flushes for 500 ms and warns on timeout; native
unread event destruction never calls IntoOpaque::from_ptr. The outstanding
conversion multiset returns a conversion on delivery/refusal or after client and
queue destruction. It includes null/equal encodings and opaque types without drop
glue. No callback/result is synthesized. Existing purge, flush, callback order,
timeouts, transport and threaded/future producer behavior stay unchanged.

Regression owner: `producer::base_producer::ownership_tests`, including actual
retained event Arcs for success/error and callback unwind, forced unread reports,
refused send and conversion multiplicity. The `native-test-adapter` feature exposes
only a fixture hook after callbacks while the actual report event remains live;
release users do not enable it. The cfg(test) probes mark completion after the
actual C client/queue/event destructors; unread reclamation asserts both native
owners are gone before it runs. Native sends exercise duplicate and null encodings,
not a separate fake conversion owner. A refused native topic factory now returns
its typed last error through the existing KafkaResult instead of unwrapping NULL.

macOS arm64 focused run: `cargo test -p rdkafka --lib --no-default-features
--features cmake-build,tokio,ssl-vendored,libz-static,zstd -- ownership_tests
refused_topic_creation_is_a_typed_error` passed all six named tests. The native
gitlink is a53ce7a0e58af252db00399832c36d9640118eb3, merging the current native
`boundless` clarification ed45278c without changing the reviewed W17d native
source. This preserves the transmitted-commit refusal rationale alongside the
W17d entry. Strict Clippy and the consumer build are recorded separately; no
full integration/platform lane is claimed.

## W5-D6: open native statuses and owned selected reply facts

Upstream `598ac4ba` rustifies `rd_kafka_resp_err_t` and maps a finite list of
named codes. Native librdkafka passes through arbitrary signed wire i16 errors;
an unnamed value such as 30000 is therefore already an invalid Rust enum at the
FFI boundary. The canonical bindgen command now generates only this enum as a
transparent integer newtype. Other enums keep their existing representation.
`RDKafkaErrorCode` retains every named variant and adds `UnknownCode(i32)`;
`raw_code()` preserves the integer, Display uses native err2str, and `name()`
exposes the existing native err2name accessor to safe consumers. Unknown's
existing -1 identity is unchanged. No native behavior or retry policy changes.

The native projection is copied into owned `BrokerReply`/`ReplyTarget` facts
before its owner dies. `KafkaError::BrokerReply` preserves the original error,
and complex errors expose their optional reply. Both borrowed-message and
consumer event error routes use the native getter. Native fallback diagnostics,
flags and status remain independent of wire code/explanation. Peer text uses
its decoded byte length, including embedded NUL, without trimming or fallback.

Admin errors retain their resource keys and complex native errors; config errors
are checked before presenting entries as success. Inherent richer partition,
commit and group APIs retain completed results and the independent overall error.
The old Consumer trait signatures share the same implementation. Group broker
errors are a per-call collection, and fatal details copy the existing first-fatal
owner. No client-wide last-error cache, retry, alternate sender or completion
event is added. The native gitlink includes the corresponding W5-D6 custody
patch, preserving W17b transport, W17d populations/opaque ownership and the prior
transmitted-commit policy.

Regression: `tests/test_failure_rows.rs` uses real scripted Kafka frames and the
native mock broker. It covers unnamed status 30000 before conversion, reordered
keyed admin results, native-normalized wire 7, exact and absent explanations,
failed configs, DeleteRecords fanout custody, partial/unanswered offsets, both
Fetch error routes and request scope, complete partial groups, multiple broker
errors, and transaction/first-fatal facts after native owner destruction. Native
`0000`/`RD_UT_TEST=failure_rows` additionally exercises callback order and earlier
EndTxn source selection. Results are recorded with the consumer implementation;
these focused checks do not claim a complete integration/platform lane.

Focused macOS arm64 validation with Rust 1.97.0: the six `test_failure_rows`
tests pass, as do the five existing delivery-event/opaque ownership tests,
fallible topic creation and the updated native Display test. Native `0000`
with `RD_UT_TEST=failure_rows` passes at `3ba92052`. The test-only message pointer
boxes the existing destruction-probe backing to keep that instrumentation out
of the enlarged delivery error's inline storage; production message storage
and native-first destruction are unchanged. Strict library/tests Clippy still
reports the pre-existing client/config items-after-test-module warnings and
seven large-error closures in `test_low_producers`; no lint is suppressed.


### W5-D6 review correction: one conversion per native error event

Upstream 0.40.0 carries the same fix (`53cebc5`, #861); the fork takes
upstream's code. Before it, upstream master `4566e560` forwarded
RD_KAFKA_EVENT_ERROR twice for a BaseProducer: Client::poll_event calls the common handle_error_event and returns
the event, then BaseProducer::poll forwards it through a second handler. The
second handler also loses the selected reply. The producer now drops the already
forwarded error event rather than invoking the callback again; the common
conversion remains the only producer callback entry. Delivery reporting and
consumer callback/poll APIs are unchanged. No deduplication cache or new owner is
introduced.

The consumer adapter selects returned main/split poll errors as its publication
path and suppresses its own publication from the public ClientContext callback.
Its existing installed-consumer slot distinguishes that path from producer/admin
callback-only publication. Both returned routes use the same conversion, including
canonical fatal handling and exact reply custody.

Regression entry points are the consumer's existing real authentication refusal
and Fetch fixtures. They join producers before counting publications; Fetch
covers main and split queues while reserving all but one observation slot, so
redundant forwarding cannot hide as a first-match receive or false overflow.
The existing native Display test also exercises UnknownCode(i32::MAX/MIN) through
both native name and Display, with the native range-arithmetic repair in the
submodule. Focused and sanitizer results are recorded after those checks.


Review-correction validation on macOS arm64/Rust 1.97.0: all six existing
`test_failure_rows` tests and all six selected native-event ownership/topic
creation tests pass. The existing sys Display test passes both i32 extremes
through native name and Display under UBSan, with recovery disabled and the
Apple Clang runtime explicitly linked. Native source is `44fcd0e7` (its final
change only records validation). Strict library Clippy passes for rdkafka/sys;
strict library/tests Clippy reports exactly the same nine baseline diagnostics
(two client/config module-order warnings and seven large-error producer-test
closures), with no suppression or unrelated repair. Consumer publication and
Produce v9 effect results are recorded with the Boundless review correction.

### Boundless #179: fallible selected reply and group-peer text

This corrects our own W5-D6 additions (`255fe5f6` and `52c952ac`), not
upstream: `BrokerReply::from_ptr` and the group-list peer extractor used
UTF-8 `expect`s. The selected reply decoder now returns `KafkaResult<Option<_>>`:
null is absence; invalid name, explanation or peer is `InvalidResponse` with
its static field name. Length-bearing text preserves valid NUL and whitespace.
The public reply getters are fallible. Native constructors retain refusal
separately from absence; `with_reply` and `with_native_error` carry the original
error/code beneath it and never fall back to an older projection. Display/Debug
name the field without raw data; source/code access preserves the original error.

The group-list outcome refuses the whole call for an invalid peer or selected
projection, with its existing native array/list/error owners released on early
return. The delivery path keeps upstream's original `Err((error, message))`,
native event, opaque reclamation and once-only callback. No new callback,
client-wide error cache, retry, codec, cancellation or close policy is added.

Regressions: `response_text_tests::selected_reply_text_is_fallible_and_keeps_native_ownership`
(`error.rs`), `response_text_tests::group_request_peer_refusal_keeps_its_error_after_native_array_release`
(`client.rs`), and the existing real-frame `test_failure_rows` suite. On macOS
arm64/Rust 1.97.0, at base `6f4a6110` plus the #179 changes, all six new
`response_text_tests`, all seven `test_failure_rows` tests and all five
`producer::base_producer::ownership_tests` passed (exit 0), using
`cmake-build,tokio,ssl-vendored,libz-static,zstd`. Strict library/tests Clippy
exited 101 on unchanged `config.rs` module ordering and seven unchanged
`test_low_producers.rs` large-error closures, documented at the input pin.
Neither file is changed and no lint is suppressed. This is scoped validation.

## Boundless #179: header octets and additive fallible field readers

Upstream-derived `BorrowedHeaders::try_get` uses CStr for names and unwraps UTF-8,
losing NUL suffixes and panicking on invalid octets. The new inherent
`try_get_bytes` uses the native length-bearing getter. It preserves complete
names, duplicate order and null versus empty values with the existing borrow;
legacy `Headers`, `Header`, iterators and text accessors remain unchanged.
The native gitlink is `d8fbe0cfb05224b328b9350f40a0774ad04962c6`; bindings were
regenerated with the existing bindgen 0.72.1 command, retaining the open-integer
native error enum.

Additive `try_host`, `try_name`, `try_orig_broker_name`, group/member `try_*`,
`try_broker` and partition-list `try_topic` return the original `Utf8Error`
instead of their legacy readers' panic. `GroupInfo::broker` was also our W5-D6
addition; the original metadata/group/member readers are upstream-derived.
C-string field semantics stay unchanged. The new byte reader and every added
text accessor are driven by real native storage/wrappers in the six
`response_text_tests` above, including NUL, invalid, empty and valid UTF-8.
They passed on the same revision/platform/features. Boundless's real Program,
callback, rebalance and refusal effect checks are recorded in the consumer.
No full platform or landing acceptance is claimed.

B2's consumer regression is Boundless
`protocols::kafka::tests::failure_rows::malformed_rebalances_acknowledge_native_waits_without_installing_bad_topics`.
It drives real JoinGroup/SyncGroup/Heartbeat replies through the additive
`try_topic` reader: eager rejection leaves no installed partitions; cooperative
malformed Assign and its subsequent malformed Revoke preserve the valid `t:0`.
The consumer records its run result and native acknowledgement/queue/epoch
assertions; this fork adds no rebalance callback or state owner.

## W3-D6: retained manual commit completion

Upstream rust-rdkafka `598ac4ba` exposes synchronous/asynchronous commit but no
owned per-call completion queue. The former Boundless convenience method
`commit_within_outcome` submits with the existing public C
`rd_kafka_commit_queue`, then destroys its private queue after an empty bounded
poll. librdkafka may still hold that same deferred commit, so the eventual
completion is lost. The native library already provides the required queue
ownership; no native behavior, retry policy or gitlink changes are needed.

`BaseConsumer::start_commit` on Arc admits once and returns `PendingCommit`
keeping its private queue and consumer. Empty polls retain that owner; an actual
event is extracted once using the same owned W5-D6 extraction as the legacy
bounded method. The queue is destroyed before its pinned consumer. Drop releases
observation and does not cancel the native request. Native codes and selected broker replies
retain their existing extraction and ownership.

Regression coverage: `consumer::base_consumer::pending_commit_tests` drives a
real mock-broker answer already queued before the first poll, no-group native
admission refusal, an external consumer Arc dropped while pending, and the
existing native destruction probes for queue-before-client release.
`tests/test_failure_rows.rs::pending_commit_keeps_empty_polls_and_its_actual_keyed_answer`
uses the existing scripted broker and production decoder: repeated empty polls
retain the queue, reversed keys preserve unnamed and named statuses plus the
independent overall result, source event destruction precedes inspection, and
exhausted polling never submits again. A mixed wire result retains both original
keys and native propagated status 30000, independently of each selected peer projection. No synthetic event setter,
new native API, callback mailbox, retry or client-wide error cache is added.

Focused macOS arm64 validation with the consumer's Rust 1.97.0 and features
`cmake-build,tokio,ssl-vendored,libz-static,zstd`: the two new ownership/admission
unit tests and all seven `test_failure_rows` tests pass (exit 0). The initial
expectations for success provenance and propagated native overall status were
corrected to the existing W5-D6 decoder contract. Strict library/tests Clippy
exits 101 at the unchanged input-pin baseline: two items-after-test-module
errors in client.rs/config.rs and seven large-error closure errors in
tests/test_low_producers.rs. None names this patch, and no lint is suppressed.
Final consumer validation is recorded with the implementation; no full platform
or landing verdict is claimed here.

## Boundless #308 and #309: native transactional resend rule

The native gitlink moves to `753d47e3e575175c94d95817d7e625acdae35194`, which carries librdkafka's
Boundless #309 (0143 fixture, test only) and #308: a failed AddOffsetsToTxn,
TxnOffsetCommit or EndTxn attempt is sent again only when it was never
transmitted or the coordinator refused it before acting; any other failure is
returned as a retriable transactional error (see the librdkafka fork's
`PATCHES.md`). No public C API changes, so bindings and Rust sources are
unchanged. Boundless's effect check (`commit_transaction` answering a
retriable NOT_COORDINATOR, then completing on the program's repeat) is
recorded in the consumer.

## Boundless #440 and #442: admin offset reply identity and complete codec decoding

The native gitlink moves to `fedec4614edde9a0c66498b5e5e772af4bcb97eb`, which carries
librdkafka's Boundless #440, a W5-D6 correction (the AlterConsumerGroupOffsets
and ListConsumerGroupOffsets results take a broker reply's API identity from
the parsed response instead of a NULL request, which faulted), and #442: a
Fetch batch's gzip payload is decoded through every member and its LZ4 frame
to its end, and anything else fails the batch with `_BAD_COMPRESSION` (see the
librdkafka fork's `PATCHES.md`). No public C API changes, so bindings and Rust
sources are unchanged. Boundless's effect check drives crafted gzip and LZ4
batches through the Fetch reader and is recorded in the consumer.

## Group T class B: request-specific mock response delays

Boundless's Kafka transaction-offset timeout test must complete startup before
exercising the native send-offsets API limit. A short socket timeout also bounds
startup and can preempt that decision on a loaded host. `MockCluster::broker_request_error_rtts`
exposes the existing `rd_kafka_mock_broker_push_request_error_rtts` API, calling it
once per `(error, delay)` pair with count 1 so the native FIFO order is unchanged.
Native errors propagate through the existing MockCluster error mapping. No native
source, timer, cancellation, close or retry behavior changes.

Upstream rust-rdkafka `origin/master` has no wrapper for this native API. librdkafka
already uses it in `tests/0105-transactions_mock.c` (for example the
InitProducerId delay in `do_test_txn_slow_reinit` and the request delays in
`do_test_txn_coordinator_null_not_fatal`). Its
`do_test_txn_send_offsets_timeout_coord_down` separately passes a 2,000 ms API
limit after transaction startup, then checks `_TIMED_OUT` and requires-abort.
The wrapper keeps these native timeout/error behaviors; it only controls the
mock peer's response latency and adds no adapter-generated answer.

Regression consumer:
`protocols::kafka::tests::offsets_sent_to_a_transaction_without_a_group_coordinator_end_at_their_limit`
in Boundless establishes both clients and the transaction with an unexercised
startup window, delays only subsequent group-coordinator discovery, and passes
2,000 ms through its existing operation entry to the real native API. It retains
`_TIMED_OUT` and `requires_abort: true`. The consumer records its Linux/Windows
stress results with the change; no unrun platform is claimed here.

Local scoped validation on macOS arm64, Rust 1.97.0: library check and strict
library Clippy pass with no default features and
`cmake-build,tokio,ssl-vendored,libz-static,zstd,native-test-adapter`. No native
gitlink or generated binding changes are needed.

The native gitlink moves to `3f8ff9561d766af96693496f6241b419f607a8b8`, which
builds Snappy into Windows CMake builds as every other build does (see the
librdkafka fork's PATCHES.md; Boundless #595). No Rust source changes.

## Boundless #1071: polling the native consumer record queue

Upstream uses a group event queue for both records and callbacks, with
application-side forwarding for partition polling. Forwarding installed after
assignment cannot capture records already queued to the group. With the
opt-in native queue, `BaseConsumer::poll_records` only polls the queue selected
when a partition's native assignment is accepted. This includes partition
Metadata notices before Fetch start. The queue stays private and its reference
drops before the client. Regular `poll` continues to serve group callbacks.
This retains the default behavior for callers that do not opt in. Under the
native `consumer.partition.conditions` property, partition Metadata notices
and retried start-lookup errors no longer reach this queue.

Linux x86-64 pool run `rt-eb42e8e898254bc6ada1bb3b85cdfd2c` compiled and linked
against the new native gitlink. The queue ownership test and both existing
pending-commit ownership tests passed with nextest 0.9.151.

The #1071 review follow-up advances the native gitlink so an accepted
assignment owns its route even when committed-offset lookup refuses and
its fetcher never starts. No Rust binding change is needed. The queue and
pending-commit ownership tests all passed on macOS arm64 against this
gitlink with nextest 0.9.151 in pool run
`rt-b5dcb2214f214afab16800f72eabe085`.

## Boundless Kafka memory: partition conditions

`BaseConsumer::position_with_conditions()` reads `rd_kafka_assignment` once and
then only the native fork's non-creating `rd_kafka_position_conditions`, which
returns each partition's application position and its Metadata and start
conditions (`PartitionConditions`). Upstream `position()` calls
`rd_kafka_position`, which can create a desired partition handle; this reader
creates none and sends no request. The native gitlink adds the two opt-in
properties `consumer.partition.conditions` and `metadata.cache.interest`; see
the librdkafka fork's `PATCHES.md`.

The queue, pending-commit ownership and transport tests (14) passed with
nextest on macOS arm64 against `8cf50e24` (pool run
`rt-e094d74ea71644039246e4876ccef5fe`) and on Windows x86-64 against
`590d14b0`, whose only change is the native gitlink (pool run
`rt-bfb45a1d369f45168548185677dd80a2`).

The native gitlink moves to `bfa59d3f`, which keeps Metadata cache hints under
`metadata.cache.interest` and advances the full-reply generation only under
that property (see the librdkafka fork's `PATCHES.md`). No Rust change.

The native gitlink moves to `b7dc5023`, which builds every Metadata cache
entry with no full-reply generation (see the librdkafka fork's
`PATCHES.md`). No Rust change.

## Preserve an explicitly supplied producer timestamp

The upstream producer presents `None` and `Some(0)` to librdkafka as zero.
Boundless Produce distinguishes an omitted timestamp from an explicit Unix
epoch time. Use the fork's opt-in exact timestamp tag for `Some` and keep the
legacy native default for `None`. The Boundless Kafka epoch-zero test checks
the corresponding wire records and delivery reports.

## Checked unsubscribe

Upstream's `Consumer::unsubscribe` returns unit and discards the C status.
Boundless's Kafka consumer maintenance needs the actual result, including
when the group dispatcher returns a fatal status after local preflight.
`BaseConsumer::unsubscribe_checked` exposes that status without changing
the legacy trait. Boundless's unsubscribe fatal-race test checks the
original typed Failure and selected Connection end.

## Checked subscribe

Upstream's `Consumer::subscribe` turns librdkafka's refusal into
`KafkaError::Subscription(String)` and drops the native code, so a repeated
topic or a malformed pattern (`_INVALID_ARG`) reaches the caller as text only
(Boundless #1615). `BaseConsumer::subscribe_checked` returns
`KafkaError::Global(code)` from the same native call, like
`unsubscribe_checked`; the legacy trait method shares the topic-list
construction and C call and keeps its string error. `StreamConsumer` still
delegates the legacy method. Error path compared with upstream: the native
call and its result are unchanged, only the code is kept. Boundless's
`kafka_batch_invalid_subscription_keeps_the_native_refusal` checks the
Program's `-186` / `_INVALID_ARG` answer.

## kafka-2 position currency

The native gitlink moves to the librdkafka fork's kafka-2 patches (Fetch
replies and their out-of-range resets apply only to the current position; a
Tail start is counted back once; Stored Seek refusal before a version is
issued; recoverable terminal offset reset; assignment change refused when a
forced clear replaces it; and upstream #5213), recorded in that fork's
`PATCHES.md`. No public C API changes, so bindings are unchanged.

## Typed overall partition Seek error

Upstream stringifies the native Seek error. The Boundless outcome-bearing
entry already retains independently completed partition rows. Keep its
overall native error alive through Rust projection so a partial timeout or
an instance-termination result exposes the original name, code and detail.
The ordinary upstream Seek shapes retain their existing behavior.
Boundless's native partial-Seek fixture observes the actual C timeout and
the Program's per-partition result and overall code.

## Boundless #2096 · counted group text

[Upstream #5717](https://github.com/confluentinc/librdkafka/issues/5717)
reports truncated client IDs. In addition, the ListGroups follow-up can ask
DescribeGroups for a different group when the listed ID contains NUL.
Boundless Kafka list_groups in operations.rs needs the original identity and
complete member text. Carry the listed slices through request construction
and retain byte lengths for group and member strings through Rust decoding.
A null listed ID fails that broker's result before targeting another group.
Other error, retry and timeout handling is unchanged.

The wrapper's kafka_group_list_uses_the_complete_listed_id_and_member_text
captures both requested IDs and checks distinct member suffixes.
group_and_member_text_are_fallible checks full UTF-8 fields.

## Boundless #2268 · ListOffsets on the common client

Expose the existing counted partition outcome on Client so an admin or
producer can query the two bounds separately. The combined native watermark
helper can lose a failed bound (confluentinc/librdkafka#5716). The consumer
uses the same method. Retire this extension when the common API supplies
partition results with broker replies. Run kafka_partial_offsets_survive_native_error.

## Boundless #2441 · SaslAuthenticate v2

Select the native flexible codec for v2-only peers. The wrapper test
kafka_flexible_authentication checks handshake v1, the counted token and
both headers. Retire with upstream v2 support.

## Boundless #2440, #2451, #2439 · administrative writes

CreateTopics and AlterConfigs accept counted keys and nullable values.
Carry their lengths through copying and serialization. Route the empty
BROKER resource as cluster defaults without converting it to broker zero.
Keep the single named broker restriction. Remove when equivalent upstream
interfaces are available. The wrapper test admin_counted_configs_and_broker_defaults
captures both requests and checks the returned default resource.

## Boundless #2425 · transactional consumer offsets

Boundless src/protocols/kafka/operations.rs sends live consumer metadata
with SendOffsetsToTransaction. Upstream librdkafka can negotiate
TxnOffsetCommit v0–2 and silently omit the generation, member or instance.
Require v3 when any of these is present. Keep group-only negotiation and
the existing unsupported-version error path, including its abort requirement.
Timeouts, retries and shutdown are unchanged.

The rust-rdkafka test joined_offsets_require_txn_offset_commit_v3 checks
that v2 sends no offset commit and allows abort after AddOffsetsToTxn,
and that v3 sends membership and commits. Retire the patch when upstream
prevents this downgrade.

## Boundless #2439, #2441, #2096 · reply attribution

Boundless src/protocols/kafka/operations.rs uses an empty BROKER name
for cluster defaults in alter_configs. Upstream rejects empty names.
Only an actual zero-length BROKER reply may match the new default.
A null BROKER name or a nonempty one starting with NUL takes the
unexpected-resource parse error before C string conversion. For named
resources see the counted-name repair for Boundless #2453. A reply
with an embedded NUL cannot match by prefix.
Retry and timeout handling is unchanged.

admin_default_requires_an_empty_reply_name checks both invalid names
and a refusal for the empty name. The Boundless test
kafka_configuration_writes_keep_counted_values_and_broker_destinations
distinguishes that refusal from broker zero.

Keep the upstream SASL refusal order for kafka_connect. After the code
and message, return an authentication failure before decoding success
fields, even if the lifetime is missing. Flexible success still reads
the token, lifetime and tags. Retry and timeout handling is unchanged.

kafka_group_list_rejects_null_id_before_describe verifies that a null ID
in ListGroups returns the broker's parse error and sends no DescribeGroups.

## Boundless #2797 · retry wait after many retries

The native gitlink moves to `fae3cf40`, which carries the unreleased upstream
correction 74c584019d53aa477f4229a859f8940c14505bf8
([#5656](https://github.com/confluentinc/librdkafka/pull/5656)). A message's
retry wait no longer overflows after many retries. The gitlink also takes in
the record of the runtime Metadata and record header bounds. No Rust source,
binding or version changes. Set `message.send.max.retries` to at most
2147483646. See the librdkafka fork's `PATCHES.md` for the bound, the
regressions and when to retire the patch.

## Boundless #2823 · Consumer assignment Metadata

The native gitlink takes the pending assignment fix in librdkafka
`680c93718`. The consumer protocol needs partial Metadata by topic ID before
it can create handles for pattern matches. Boundless enables bounded cache
retention in src/protocols/kafka/profile.rs. No Rust source, binding, feature
or version changes. See the native PATCHES.md for the lifetime, tests and
retirement condition.

## Boundless #2860 · Consumer rejoin reason

The native gitlink takes librdkafka 69e56fd8d. Consumer unassignment in
Boundless src/protocols/kafka/runtime.rs can otherwise end the process
on a Windows runtime check. No Rust code, features or bindings change.
See the native PATCHES.md for the cgrp regression and retirement condition.

## Boundless Kafka waits · nonempty notifications

Boundless src/protocols/kafka/runtime.rs serves each client from one thread.
That thread waits for native events, records, commands, delivery room and its
own stop together. Polling with a timeout can wait for only one of them, so
closing a producer or delivering the first record to an idle consumer waited
for the poll to expire.

`BaseProducer`, `AdminClient` and `BaseConsumer` have `set_nonempty_callback`
and `queued_events`. `BaseConsumer::queued_records` replaces
`record_queue_len_for_tests`. Upstream has the callback for `BaseConsumer`
only, on its group queue. Here it also covers the separate record queue when
that queue is enabled. The callback fires when a queue becomes nonempty, so a
caller reads the lengths before it waits. A caller that sets no callback sees
no change. Each owner clears its callbacks before it frees them. Native code
calls the callback under the queue lock that clearing takes.

Upstream's `AdminClient::drop` joins its answer thread, which notices the stop
only when a 100 ms poll expires. When no request is unanswered, drop now wakes
that poll. Each request's opaque holds a share of `unanswered` until the thread
takes its answer.

While a request is unanswered, drop behaves as upstream. An answer that arrives
within the poll in progress completes its future. A later one has nobody to
take it: the future stays pending and its sender leaks. That is upstream's
defect, unchanged here. Boundless waits for its admin operations before it
drops the client. Reassess when upstream completes or cancels such requests.

Regressions: nonempty_callback_follows_the_report_queue_until_replaced_or_dropped,
nonempty_callback_reports_a_record_without_a_group_event,
nonempty_callback_reports_a_group_queue_event,
nonempty_callback_reports_a_maintenance_event_until_dropped,
dropping_an_idle_client_wakes_its_polling_thread, whose one-hour poll only the
wake can end, and
dropping_a_client_still_completes_a_request_answered_within_the_poll. Retire
the patch when an upstream release provides these notifications and the wake.
No native gitlink or binding changes are needed.

## Boundless #2830 · committed offset query after a coordinator error

The native gitlink takes librdkafka 89c5d7d24. An assignment in Boundless
src/protocols/kafka/runtime.rs that starts at the committed offset could
otherwise wait forever after NOT_COORDINATOR, or start at the offset fetched
for a former assignment of the same partition. No Rust code, features or
bindings change. See the native PATCHES.md for the behavior, the 0199
regression and the retirement condition.

## Boundless #3207, #3499, #3515, #3520 · broker reply fields

The librdkafka at the native gitlink checks a Metadata row's name, a
heartbeat's member ID length, a leader change's partition number and a listed
partition's position. See the native PATCHES.md for each reason, regression
and retirement condition.

MetadataTopic::try_name returns Ok(None) for a topic the broker sent without
a name. Upstream's name() reads the pointer unchecked. Boundless
src/protocols/kafka/operations.rs reads every row of a Metadata reply and
reports a missing name as an invalid response.
a_topic_without_a_name_reads_as_none covers the conversion and
Boundless a_metadata_row_without_a_name_is_an_invalid_response covers the
reply. Retire with try_name.

## Broker discovery (Boundless #3139)

With librdkafka a545e1b6, Boundless Kafka open_metadata calls
`Client::fetch_broker_metadata`. Upstream 0.40.0 offers one topic or all
topics. The new call asks for brokers alone where Metadata v1 or later is
available. The two calls share timeout conversion, ownership of the returned
Metadata and the existing MetadataFetch error and broker reply conversion.
Keep any requested topic alive through the native call. No extra wait,
retry or shutdown path is added. The sys bindings preserve the new
`_METADATA_LIMIT` code for replies above the runtime bound, including
subscription refresh failures. Reassess when upstream offers equivalent
broker discovery and reply details. Boundless regressions
`broker_discovery_keeps_small_topics_usable` and
`regex_refresh_reports_the_metadata_limit` use the pinned native broker fixture.

## Ordered record headers (Boundless #3140)

With librdkafka a967e82d77790ae043685aceb2909b58a81873fb, expose the checked
header accessor as BorrowedMessage::try_headers. Upstream 0.40.0 maps
all parse failures to absence. Preserve that convenience API while letting
Boundless distinguish absent, malformed and over-limit before delivering
a record. The call borrows the same message without new waits or retries.
The Boundless Kafka codec tests check delivery and ordered failure in a
real fetch. Retire with an equivalent fallible upstream accessor.

### Metadata count at refusal (Boundless #3139)

With librdkafka 7214a3f5bc7afb8efd57f39410995e36b73f8ff8, retain our local Metadata limit
description on synchronous errors and consumer queue errors. The upstream
conversion keeps only the code on these paths. The ordinary client callback
already receives the reason. No change to waits, cancellation or retries.
Boundless Kafka tests assert the observed counts on v0 open, full Metadata
and regex refresh. Retire with the native limit extension.

## OffsetFetch row facts (Boundless #3749)

Upstream 0.40.0 exposes partition metadata only as asserted UTF-8 and
does not expose the offset's leader epoch through the safe list element.
Borrow the original bytes by length and wrap the existing C getter.
Keep metadata() and the request, timeout and error paths unchanged.
Boundless committed rows use these accessors for successful and retained
answers. The independent OffsetFetch fixture in Kafka failure_rows checks
embedded NUL, invalid UTF-8 and known and absent epochs. Retire when both
accessors are available upstream.

### Structured Metadata limit (Boundless #3139)

Use librdkafka 98baa4a6d31cb052e666ca7d4a6d1dc51b8fea37 to take the maximum and first
observed count from the same error or event, alongside the native text.
Keep the previous classification for an unmeasured error. Neither synchronous
nor queued handling introduces waits or retries. The Boundless Program
regression tests all three paths. Retire with the native guard.

## Group configuration source (Boundless #2087)

Backport fede1024/rust-rdkafka #891, a944a841facc0b803c49eba00e9232b9176a74c2.
The 0.40.0 extractor rejects a group override (8) as an unknown source,
discarding the entire DescribeConfigs response. Keep the upstream mapping
and test_group_config_source. Boundless operations::source publishes the
group source alongside the other resource results. No change to transport,
timeouts, cancellation or unknown sources. Remove when a release includes it.

## Log delivery and generated declarations (Boundless #3724)

The client construction patch in 41924c20 honors an explicit
`log.queue=false`. Upstream always enables the queue and routes it to
the main queue. Boundless runtime and state validation clients cannot
depend on polling that queue to drain logs. Install native_synchronous_log
instead, use the existing client context and contain callback panics.
This changes log dispatch only. Default queue users and request deadlines,
cancellation, retries and close are unchanged. Boundless reply_fields
observes native leader updates through the synchronous callback.
Keep until upstream supports this mode or the runtime no longer needs it.

The 0.40.0 fork omitted 47 public FFI declarations present in upstream
and in the 2.16.0 headers. Regenerated with rdkafka-sys/update-bindings.sh
and bindgen 0.72.1, taking the missing message, share and mock functions
and their types. The function set is upstream's plus the runtime functions.
Keep the open error newtype. Compare the exported names on regeneration
and run the wrapper and sys library tests. No new runtime behavior.

## Ignored classic subscriptions (Boundless #3528)

Expose the counted member and pattern as borrowed slices for the duration
of the synchronous JoinGroup callback with generation and index. The
Boundless Kafka runtime publishes a connection observation. The callback
cannot unwind across C or change assignment, retry or close decisions.
Exercise with the scripted classic leader regression. Retire with the
native literal-only patch when upstream offers equivalent notification.

## Unexpected Produce target (Boundless #3695)

Borrow the unrelated topic bytes and partition from the owning delivery
event. Boundless Delivery::from_native distinguishes this local bad reply
from a broker refusal for the requested record. The relay tests check
the original assignment, uncertainty and the unrelated key. No resend,
timeout or cancellation policy lives in this getter. Retire with an
equivalent upstream delivery report.

## Fetch source on borrowed messages (Boundless #3775)

Boundless Kafka runtime::admit needs the broker that supplied this
message and the epoch in its record batch. A later Metadata lookup
cannot recover either. Wrap the existing librdkafka getters in
BorrowedMessage. Only a successful Fetch may use the epoch getter.
Keep zero and omit unknown IDs and epochs. No changes to polling,
ownership, timeout, retry or error handling. The Boundless
a_record_keeps_its_fetch_broker_and_batch_epoch regression reads an
older batch after a leader change. Retire when upstream provides both
safe accessors.

## Boundless #3817 · ListOffsets timestamps

Upstream v0.40.0 has no accessor for the ListOffsets reply timestamp on
TopicPartitionListElem. Expose the private native value on the borrowed
row for the Server Kafka offsetsForTimes result and its retained errors.
Only the wire sentinel -1 means absent. Request handling and errors stay
unchanged. kafka_partial_offsets_survive_native_error checks a copied
partial reply, zero, an unavailable value, a missing row and OffsetFetch.
Retire with the native patch when upstream supplies this field per row.

## Boundless #3770 · client population refusal

Expose our native population snapshot through RDKafkaError::population.
The Server Kafka fatal handler can report the specific target and counts
without parsing text or consulting a live client. The existing error,
retry and lifetime rules stay intact. refused_topic_creation_is_a_typed_error
reads the selected refusal after release. Retire with the C getter.

## Boundless #3771 · rejected frame

Copy rd_kafka_event_response_frame while the error event is alive on
both the consumer poll and client callback paths. ResponseFrame keeps
BadMessage as its native code. test_failure_rows checks matched and
unknown ids after event and consumer destruction. Boundless reads the
facts for limit_exceeded. Retire with equivalent upstream details.

## Boundless #3772 · pending handoff capacity

The supplied adapter snapshots its own pending count and capacity at
refusal in PendingSocketPairs. Boundless downcasts this cause before
generic transfer handling. The permit order, callback and releases stay
unchanged. The transport tests cover refusal, both release paths and the
retained count. Retire with the supplied adapter or equivalent typed
admission errors.

## Boundless #2424 · Produce format refusals

Pin the librdkafka #2424 repair. BorrowedMessage::refused_produce_format
copies the leader, negotiated Produce version, magic and missing fields
from the delivery event while it lives. This distinguishes an unsupported
record from other local UnsupportedFeature errors without inventing a
broker response. tests/test_failure_rows.rs checks a record with headers
and epoch zero between two encodable records on magic zero.
Retire this binding when upstream exposes equivalent delivery facts.

## Boundless #2226 · DescribeConfigs names and values

Upstream 0.40.0 reads both as terminated strings, losing all bytes
after a NUL. Use the native counted accessors while the event owns
the entries, preserving the existing UTF-8 replacement and null policy.
Boundless publishes these fields on success and resource failure.
tests/test_failure_rows.rs describe_configs_preserves_counted_entries
checks common prefixes, embedded NUL, empty and missing values.
Retire when upstream provides complete strings.

## Boundless #3233 · local Produce size refusal

BaseProducer::send_with_size surfaces the native pre-enqueue comparison
as ProduceLimit. Boundless uses this entry to explain local size errors.
The existing send method keeps the upstream MessageProduction error and
the same record on failure. Neither changes delivery, retry, close or
queue ownership. tests/test_failure_rows.rs checks the local maximum,
the first excess byte and an exact fit on the same producer. Retire
when upstream exposes the per-call comparison.

## Boundless #3723, #2278 and #2427 · Runtime lookup results

Carry the native runtime Metadata layout regression (0000 metadata_layout).
Expose the named maximum timestamp selector separately from ordinary
offsets. Boundless offsets_for_times and watermarks read the leader's
unsent request facts from the row. No retry or timeout changes in Rust.
Run test_failure_rows list_offsets_preserves_unsent_selectors_only_for_the_refused_call.
Drop the additions when the stable API exposes both facts and selector.

## Boundless #3233 · Producer queue admission

Carry librdkafka's original runtime queue debit and expose the refused
admission's byte and message counts through BaseProducer::send_with_size.
Ordinary send and its queue retry callers keep MessageProduction(QueueFull).
No timeout, ownership or retry change in Rust. Boundless retains the
snapshot with enqueue_rejected. Run test_failure_rows
producer_queue_refusal_preserves_the_original_record_and_snapshot.
Retire when upstream charges runtime keys and headers and exposes these
same admission facts.

## Boundless #3233 · producer record framing

The runtime selects message.max.bytes from the raw body budget. Keep the
native estimator and its two worst-case header lengths together in
rd_kafka_produce_message_max_bytes. Check the Rust binding in
producer_limit_includes_record_and_header_lengths and the configuration
bounds in ut_local_produce_size. This is integration policy on 2.16.0.
Retire when the public API exposes equivalent sizing or the runtime no
longer needs a separate raw budget.
