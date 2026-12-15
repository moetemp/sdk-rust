//! The Stream markers. A `core_stream_flush` marker records the result of one `FlushStream`, or,
//! with `seq` 0, how far the appends to one Stream are settled when a Workflow Task completes. A
//! `core_stream_read` marker records the read results that one Workflow Task delivers. History
//! keeps each marker, so later Core versions must still decode the JSON of a flush marker and the
//! binary proto of a read marker that this one writes.

use super::{digest::Digest, failure_of};
use crate::worker::workflow::WFMachinesError;
use prost::Message;
use std::{
    collections::HashMap,
    num::{NonZeroU32, NonZeroU64},
};
use temporalio_common::protos::{
    constants::{STREAM_FLUSH_MARKER_NAME, STREAM_READ_MARKER_NAME},
    coresdk::{
        AsJsonPayloadExt, FromJsonPayloadExt,
        external_data::{
            StreamFailure, StreamFlushMarkerData, StreamReadMarkerData, StreamReadPage,
            StreamReadResult, StreamReadSource, stream_flush_marker_data, stream_read_result,
        },
        workflow_activation::{ResolveStreamFlush, StreamFlushed, resolve_stream_flush},
    },
    temporal::api::{
        common::v1::{Payload, Payloads},
        history::v1::{HistoryEvent, MarkerRecordedEventAttributes, history_event},
    },
};
use temporalio_streams::proto::{StreamErrorReason, sdk::StreamRef};

/// Must not change, because History holds markers written by earlier releases.
const MARKER_DATA_KEY: &str = "data";

// History holds read markers with this metadata, so it must not change. The type is spelled out,
// so a rename of the proto can't change the `messageType` of new markers.
const READ_MARKER_ENCODING: &[u8] = b"binary/protobuf";
const READ_MARKER_TYPE: &[u8] = b"coresdk.external_data.StreamReadMarkerData";

/// The data of a Stream marker, decoded from a marker event or built for a marker command.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum StreamMarker {
    Flush(StreamFlushMarkerData),
    Read(ReadMarker),
}

/// The data of a `core_stream_read` marker, with the Stream of each entry in place of its index in
/// `sources`.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ReadMarker {
    pub(crate) reads: Vec<ReadEntry>,
    pub(crate) counts_earlier_tasks: bool,
}

/// One read result that Workflow code received, without the Records.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct ReadEntry {
    pub(crate) seq: u32,
    pub(crate) stream: StreamRef,
    pub(crate) activation_index: u64,
    pub(crate) activation_sub_index: u32,
    pub(crate) after_offset: Vec<u8>,
    pub(crate) result: ReadResult,
}

/// The result of a read as Workflow code received it, without the Records.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ReadResult {
    /// A page with Records. `record_bytes` is their size as a read's `max_bytes` counts it. A
    /// Record adds its framing bytes, so a page with Records has a nonzero size.
    Page {
        record_count: NonZeroU32,
        digest: Digest,
        record_bytes: NonZeroU64,
    },
    /// A page with no Records, because the Store had none when the wait of the read was over.
    Empty,
    /// A page with no Records, because the read time of the Workflow Task cut the wait of the read.
    Cut,
    /// The Store refused the read.
    Failure(StreamFailure),
}

/// Why a page from a marker can't become a [`ReadResult`].
pub(crate) enum BadPage {
    CountDigestDisagree,
    BytesWithoutRecords(u64),
    RecordsAndCut,
    RecordsWithoutBytes,
    UnknownDigest,
}

impl From<&ReadResult> for stream_read_result::Result {
    fn from(result: &ReadResult) -> Self {
        let page = stream_read_result::Result::Page;
        match result {
            ReadResult::Page {
                record_count,
                digest,
                record_bytes,
            } => page(StreamReadPage {
                record_count: record_count.get(),
                digest: Vec::from(*digest),
                record_bytes: record_bytes.get(),
                wait_cut: false,
            }),
            ReadResult::Empty => page(StreamReadPage::default()),
            ReadResult::Cut => page(StreamReadPage {
                wait_cut: true,
                ..Default::default()
            }),
            ReadResult::Failure(failure) => stream_read_result::Result::Failure(failure.clone()),
        }
    }
}

impl TryFrom<StreamReadPage> for ReadResult {
    type Error = BadPage;
    fn try_from(page: StreamReadPage) -> Result<Self, BadPage> {
        if (page.record_count == 0) != page.digest.is_empty() {
            return Err(BadPage::CountDigestDisagree);
        }
        Ok(match NonZeroU32::new(page.record_count) {
            None if page.record_bytes > 0 => {
                return Err(BadPage::BytesWithoutRecords(page.record_bytes));
            }
            None if page.wait_cut => ReadResult::Cut,
            None => ReadResult::Empty,
            Some(_) if page.wait_cut => return Err(BadPage::RecordsAndCut),
            Some(record_count) => {
                // Replay checks the Records that it reads again against the digest.
                let digest =
                    Digest::try_from(&page.digest[..]).map_err(|_| BadPage::UnknownDigest)?;
                let record_bytes =
                    NonZeroU64::new(page.record_bytes).ok_or(BadPage::RecordsWithoutBytes)?;
                ReadResult::Page {
                    record_count,
                    digest,
                    record_bytes,
                }
            }
        })
    }
}

impl ReadEntry {
    /// Returns the entry as a marker holds it, with its Stream at index `source` of `sources`.
    pub(crate) fn proto(&self, source: u32) -> StreamReadResult {
        StreamReadResult {
            seq: self.seq,
            source,
            activation_index: self.activation_index,
            activation_sub_index: self.activation_sub_index,
            after_offset: self.after_offset.clone(),
            result: Some((&self.result).into()),
        }
    }
}

/// Builds the job that delivers the flush result of `data` to Workflow code. Live runs and replays
/// both build it from the marker data, so Workflow code receives the same job either way.
pub(crate) fn flush_job(data: &StreamFlushMarkerData) -> ResolveStreamFlush {
    let status = data.result.as_ref().map(|result| match result {
        stream_flush_marker_data::Result::Flushed(flushed) => {
            resolve_stream_flush::Status::Flushed(StreamFlushed {
                last_offset: flushed.last_offset.clone(),
            })
        }
        stream_flush_marker_data::Result::Failure(failure) => {
            resolve_stream_flush::Status::Failed(failure_of(failure))
        }
    });
    ResolveStreamFlush {
        seq: data.seq,
        status,
    }
}

pub(crate) fn marker_details(marker: &StreamMarker) -> HashMap<String, Payloads> {
    let data = match marker {
        // Marker data contains no maps, so serializing can't fail.
        StreamMarker::Flush(data) => data
            .as_json_payload()
            .expect("The data of a Stream marker has a JSON form"),
        StreamMarker::Read(read) => {
            // `sources` lists each Stream once, in the order of its first entry.
            let mut sources: Vec<StreamReadSource> = vec![];
            let mut reads = Vec::with_capacity(read.reads.len());
            for entry in &read.reads {
                let stream = &entry.stream;
                let known = sources.iter().position(|source| {
                    source.stream_id == stream.id && source.store == stream.store
                });
                let source = known.unwrap_or_else(|| {
                    sources.push(StreamReadSource {
                        stream_id: stream.id.clone(),
                        store: stream.store.clone(),
                    });
                    sources.len() - 1
                });
                let source = u32::try_from(source).expect("The Streams of a marker fit in a `u32`");
                reads.push(entry.proto(source));
            }
            let data = StreamReadMarkerData {
                sources,
                reads,
                counts_earlier_tasks: read.counts_earlier_tasks,
            };
            Payload {
                metadata: HashMap::from([
                    ("encoding".to_string(), READ_MARKER_ENCODING.to_vec()),
                    ("messageType".to_string(), READ_MARKER_TYPE.to_vec()),
                ]),
                data: data.encode_to_vec(),
                ..Default::default()
            }
        }
    };
    HashMap::from([(MARKER_DATA_KEY.to_string(), data.into())])
}

/// Decodes a Stream marker event. Returns `None` for any other event, and an error if the marker
/// doesn't decode or holds a result this Worker can't deliver.
pub(crate) fn peeked_marker(event: &HistoryEvent) -> Option<Result<StreamMarker, WFMachinesError>> {
    let history_event::Attributes::MarkerRecordedEventAttributes(marker) =
        event.attributes.as_ref()?
    else {
        return None;
    };
    match marker.marker_name.as_str() {
        STREAM_FLUSH_MARKER_NAME => Some(decode_flush(marker).map(StreamMarker::Flush)),
        STREAM_READ_MARKER_NAME => Some(decode_read(marker).map(StreamMarker::Read)),
        _ => None,
    }
}

/// Whether `event` records a Stream read marker, without decoding it. Replay uses this to find the
/// markers whose Records it must read before the machines apply the events.
pub(crate) fn is_read_marker(event: &HistoryEvent) -> bool {
    matches!(
        event.attributes.as_ref(),
        Some(history_event::Attributes::MarkerRecordedEventAttributes(marker))
            if marker.marker_name == STREAM_READ_MARKER_NAME
    )
}

fn bad(why: String) -> WFMachinesError {
    WFMachinesError::Fatal(format!("The Stream marker {why}"))
}

fn data_of(marker: &MarkerRecordedEventAttributes) -> Result<&Payload, WFMachinesError> {
    marker
        .details
        .get(MARKER_DATA_KEY)
        .and_then(|payloads| payloads.payloads.first())
        .ok_or_else(|| bad("has no data".to_string()))
}

/// A failure is built from its reason, and a later Core version may record a reason this one
/// doesn't know.
fn check_reasons<'a>(
    failures: impl IntoIterator<Item = &'a StreamFailure>,
) -> Result<(), WFMachinesError> {
    let unknown = failures
        .into_iter()
        .find(|failure| StreamErrorReason::from_str_name(&failure.reason).is_none());
    match unknown {
        Some(failure) => Err(bad(format!(
            "has a failure with the reason `{}`, which this Worker doesn't know",
            failure.reason
        ))),
        None => Ok(()),
    }
}

fn decode_flush(
    marker: &MarkerRecordedEventAttributes,
) -> Result<StreamFlushMarkerData, WFMachinesError> {
    let data = StreamFlushMarkerData::from_json_payload(data_of(marker)?)
        .map_err(|error| bad(format!("doesn't decode: {error}")))?;
    let failed = match &data.result {
        None => return Err(bad(format!("has no result of flush {}", data.seq))),
        Some(stream_flush_marker_data::Result::Failure(failure)) => Some(failure),
        Some(stream_flush_marker_data::Result::Flushed(_)) => None,
    };
    let refused = data
        .refusals
        .iter()
        .filter_map(|refusal| refusal.failure.as_ref());
    check_reasons(failed.into_iter().chain(refused))?;
    Ok(data)
}

fn decode_read(marker: &MarkerRecordedEventAttributes) -> Result<ReadMarker, WFMachinesError> {
    let payload = data_of(marker)?;
    let metadata = |key: &str| payload.metadata.get(key).map(Vec::as_slice);
    if metadata("encoding") != Some(READ_MARKER_ENCODING)
        || metadata("messageType") != Some(READ_MARKER_TYPE)
    {
        return Err(bad(
            "has data that isn't a binary `StreamReadMarkerData`".to_string()
        ));
    }
    let StreamReadMarkerData {
        sources,
        reads,
        counts_earlier_tasks,
    } = StreamReadMarkerData::decode(payload.data.as_slice())
        .map_err(|error| bad(format!("doesn't decode: {error}")))?;
    let reads = reads
        .into_iter()
        .map(|read| {
            let seq = read.seq;
            let source = usize::try_from(read.source)
                .ok()
                .and_then(|index| sources.get(index));
            let Some(source) = source else {
                return Err(bad(format!(
                    "has read {seq} from source {}, which it doesn't have",
                    read.source
                )));
            };
            let result = match read.result {
                None => return Err(bad(format!("has no result of read {seq}"))),
                Some(stream_read_result::Result::Failure(failure)) => {
                    check_reasons([&failure])?;
                    ReadResult::Failure(failure)
                }
                Some(stream_read_result::Result::Page(page)) => ReadResult::try_from(page)
                    .map_err(|why| {
                        let (part, reason) = match why {
                            BadPage::CountDigestDisagree => {
                                ("page", "whose Record count and digest disagree".to_string())
                            }
                            BadPage::BytesWithoutRecords(bytes) => {
                                ("page", format!("with no Records and {bytes} Record bytes"))
                            }
                            BadPage::RecordsAndCut => (
                                "page",
                                "with Records and a wait that the read time cut".to_string(),
                            ),
                            BadPage::RecordsWithoutBytes => {
                                ("page", "with Records and no Record bytes".to_string())
                            }
                            BadPage::UnknownDigest => (
                                "digest",
                                "in a format that this Worker doesn't know".to_string(),
                            ),
                        };
                        bad(format!("has a {part} of read {seq} {reason}"))
                    })?,
            };
            Ok(ReadEntry {
                seq,
                stream: StreamRef {
                    id: source.stream_id.clone(),
                    store: source.store.clone(),
                },
                activation_index: read.activation_index,
                activation_sub_index: read.activation_sub_index,
                after_offset: read.after_offset,
                result,
            })
        })
        .collect::<Result<_, _>>()?;
    Ok(ReadMarker {
        reads,
        counts_earlier_tasks,
    })
}

#[cfg(test)]
mod tests {
    use super::{super::recorded, *};
    use rand::{RngExt, SeedableRng, rngs::StdRng};
    use serde_json::{Value, json};
    use temporalio_common::protos::coresdk::external_data::{StreamFlushOffset, StreamRefusal};
    use temporalio_streams::{AppendError, AppendReason};

    fn event(name: &str, details: HashMap<String, Payloads>) -> HistoryEvent {
        HistoryEvent {
            attributes: Some(history_event::Attributes::MarkerRecordedEventAttributes(
                MarkerRecordedEventAttributes {
                    marker_name: name.to_string(),
                    details,
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    /// The one detail of `marker`, which must be under the `data` key and decode back to `marker`.
    fn encoded(name: &str, marker: StreamMarker) -> Payload {
        let details = marker_details(&marker);
        let keys: Vec<&str> = details.keys().map(String::as_str).collect();
        assert_eq!(keys, ["data"]);
        let [data] = &details["data"].payloads[..] else {
            panic!("The data is one payload");
        };
        let data = data.clone();
        let decoded = peeked_marker(&event(name, details));
        assert_eq!(decoded.unwrap().unwrap(), marker);
        data
    }

    fn digest(hash: [u8; 16]) -> Digest {
        Digest::try_from(&[&[1][..], &hash].concat()[..]).unwrap()
    }

    fn metadata(pairs: &[(&str, &str)]) -> HashMap<String, Vec<u8>> {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.as_bytes().to_vec()))
            .collect()
    }

    fn binary(data: Vec<u8>) -> Payload {
        Payload {
            metadata: metadata(&[
                ("encoding", "binary/protobuf"),
                ("messageType", "coresdk.external_data.StreamReadMarkerData"),
            ]),
            data,
            ..Default::default()
        }
    }

    // History holds markers from earlier releases, so the JSON of a flush marker, the bytes of a
    // read marker and their detail key must never change.
    #[test]
    fn the_details_of_a_known_marker_never_change() {
        let offset = |at: u64| at.to_be_bytes().to_vec();
        let flushed = stream_flush_marker_data::Result::Flushed(StreamFlushOffset {
            last_offset: offset(43),
        });
        let fenced = AppendError::operation(AppendReason::Fenced, "A later attempt wrote");
        let failed = stream_flush_marker_data::Result::Failure(recorded(&fenced));
        let flush = |seq, stream_id: &str, result| StreamFlushMarkerData {
            seq,
            stream_id: stream_id.to_string(),
            store: "redis".to_string(),
            activation_index: 1,
            activation_sub_index: 2,
            result: Some(result),
            appended_through: 7,
            refusals: vec![],
            counts_earlier_tasks: false,
        };
        let made_by_core = StreamFlushMarkerData {
            activation_index: 0,
            activation_sub_index: 0,
            refusals: vec![StreamRefusal {
                seq: 5,
                failure: Some(recorded(&fenced)),
            }],
            counts_earlier_tasks: true,
            ..flush(0, "orders", flushed.clone())
        };
        let cases = [
            (
                flush(3, "orders", flushed),
                concat!(
                    r#"{"seq":3,"stream_id":"orders","store":"redis","activation_index":1,"#,
                    r#""activation_sub_index":2,"appended_through":7,"result":{"flushed":{"#,
                    r#""last_offset":"AAAAAAAAACs="}}}"#,
                ),
            ),
            (
                flush(4, "audit", failed),
                concat!(
                    r#"{"seq":4,"stream_id":"audit","store":"redis","activation_index":1,"#,
                    r#""activation_sub_index":2,"appended_through":7,"result":{"failure":{"#,
                    r#""reason":"STREAM_ERROR_REASON_FENCED","message":"A later attempt wrote"}}}"#,
                ),
            ),
            (
                made_by_core,
                concat!(
                    r#"{"seq":0,"stream_id":"orders","store":"redis","activation_index":0,"#,
                    r#""activation_sub_index":0,"appended_through":7,"refusals":[{"seq":5,"#,
                    r#""failure":{"reason":"STREAM_ERROR_REASON_FENCED","#,
                    r#""message":"A later attempt wrote"}}],"counts_earlier_tasks":true,"#,
                    r#""result":{"flushed":{"last_offset":"AAAAAAAAACs="}}}"#,
                ),
            ),
        ];
        for (marker, json) in cases {
            let data = encoded(STREAM_FLUSH_MARKER_NAME, StreamMarker::Flush(marker));
            assert_eq!(data.metadata, metadata(&[("encoding", "json/plain")]));
            assert_eq!(String::from_utf8(data.data).unwrap(), json);
        }

        let page = ReadResult::Page {
            record_count: NonZeroU32::new(2).unwrap(),
            digest: digest([0xab; 16]),
            record_bytes: NonZeroU64::new(40).unwrap(),
        };
        let expired = ReadResult::Failure(StreamFailure {
            reason: "STREAM_ERROR_REASON_EXPIRED".to_string(),
            message: "Trimmed".to_string(),
        });
        let read = |seq, id: &str, after_offset, result| ReadEntry {
            seq,
            stream: StreamRef {
                id: id.to_string(),
                store: "redis".to_string(),
            },
            activation_index: 2,
            activation_sub_index: 0,
            after_offset,
            result,
        };
        let marker = ReadMarker {
            reads: vec![
                read(5, "orders", offset(41), page),
                ReadEntry {
                    activation_sub_index: 2,
                    ..read(6, "audit", vec![], expired)
                },
                // Workflow code read on after the page of read 5, and the read time cut that wait.
                ReadEntry {
                    activation_index: 3,
                    ..read(7, "orders", offset(43), ReadResult::Cut)
                },
            ],
            counts_earlier_tasks: true,
        };
        let data = encoded(STREAM_READ_MARKER_NAME, StreamMarker::Read(marker));
        assert_eq!(data.metadata, binary(vec![]).metadata);
        let hex: String = data.data.iter().map(|byte| format!("{byte:02x}")).collect();
        let known = concat!(
            // The sources, `orders` and `audit`, both in the Store `redis`.
            "0a0f0a066f726465727312057265646973",
            "0a0e0a05617564697412057265646973",
            // Read 5. Source 0 and sub index 0 are proto defaults, so they take no bytes.
            "1227080518022a08000000000000002932170802121101abababababababababababababababab1828",
            // Read 6, with its failure.
            "123008061001180220023a26",
            "0a1b53545245414d5f4552524f525f524541534f4e5f4558504952454412075472696d6d6564",
            // Read 7, then `counts_earlier_tasks`.
            "1212080718032a08000000000000002b32022001",
            "1801",
        );
        assert_eq!(hex, known);
    }

    // A later Core version may record a result this one can't deliver. That must fail the
    // Workflow Task rather than panic the Worker or count as nondeterminism.
    #[test]
    fn a_marker_that_this_core_cannot_deliver_fails_the_task() {
        let fatal_with = |seq: u32, result: Value, refusals: Value| {
            let data = json!({
                "seq": seq, "stream_id": "s", "store": "mem", "activation_index": 0,
                "activation_sub_index": 0, "result": result, "appended_through": 0,
                "refusals": refusals,
            });
            let payload = data.as_json_payload().unwrap();
            let details = HashMap::from([(MARKER_DATA_KEY.to_string(), payload.into())]);
            match peeked_marker(&event(STREAM_FLUSH_MARKER_NAME, details)) {
                Some(Err(WFMachinesError::Fatal(message))) => message,
                other => panic!("expected a fatal marker error, received {other:?}"),
            }
        };
        let fatal = |seq, result| fatal_with(seq, result, json!([]));
        assert!(fatal(99, json!({"later": {}})).starts_with("The Stream marker doesn't decode:"));
        assert_eq!(
            fatal(99, Value::Null),
            "The Stream marker has no result of flush 99"
        );
        assert_eq!(
            fatal(
                99,
                json!({"failure": {"reason": "FUTURE", "message": "unknown"}})
            ),
            "The Stream marker has a failure with the reason `FUTURE`, which this Worker \
             doesn't know"
        );
        let flushed = json!({"flushed": {"last_offset": ""}});
        let refused = json!([{"seq": 1, "failure": {"reason": "FUTURE", "message": "x"}}]);
        assert_eq!(
            fatal_with(0, flushed, refused),
            "The Stream marker has a failure with the reason `FUTURE`, which this Worker \
             doesn't know"
        );

        let read_refusal = |payload: Payload| {
            let details = HashMap::from([(MARKER_DATA_KEY.to_string(), payload.into())]);
            match peeked_marker(&event(STREAM_READ_MARKER_NAME, details)) {
                Some(Err(WFMachinesError::Fatal(message))) => message,
                other => panic!("expected a fatal marker error, received {other:?}"),
            }
        };
        let entry = |result| StreamReadResult {
            seq: 7,
            result: Some(result),
            ..Default::default()
        };
        let page = |page: StreamReadPage| entry(stream_read_result::Result::Page(page));
        let refusal = |read: StreamReadResult| {
            let data = StreamReadMarkerData {
                sources: vec![StreamReadSource {
                    stream_id: "s".to_string(),
                    store: "mem".to_string(),
                }],
                reads: vec![read],
                counts_earlier_tasks: false,
            };
            read_refusal(binary(data.encode_to_vec()))
        };
        let with = |metadata| Payload {
            metadata,
            ..binary(vec![])
        };
        let other_type = with(metadata(&[
            ("encoding", "binary/protobuf"),
            ("messageType", "coresdk.external_data.StreamFlushMarkerData"),
        ]));
        let other_encoding = with(metadata(&[
            ("encoding", "json/plain"),
            ("messageType", "coresdk.external_data.StreamReadMarkerData"),
        ]));
        for payload in [other_type, other_encoding] {
            assert_eq!(
                read_refusal(payload),
                "The Stream marker has data that isn't a binary `StreamReadMarkerData`"
            );
        }
        assert!(read_refusal(binary(vec![0xff])).starts_with("The Stream marker doesn't decode:"));
        assert_eq!(
            refusal(StreamReadResult {
                source: 1,
                ..page(StreamReadPage::default())
            }),
            "The Stream marker has read 7 from source 1, which it doesn't have"
        );
        assert_eq!(
            refusal(StreamReadResult {
                result: None,
                ..page(StreamReadPage::default())
            }),
            "The Stream marker has no result of read 7"
        );
        let future = stream_read_result::Result::Failure(StreamFailure {
            reason: "FUTURE".to_string(),
            message: "unknown".to_string(),
        });
        assert_eq!(
            refusal(entry(future)),
            "The Stream marker has a failure with the reason `FUTURE`, which this Worker \
             doesn't know"
        );
        let version_1 = [vec![1], vec![0; 16]].concat();
        let records = StreamReadPage {
            record_count: 2,
            digest: version_1.clone(),
            record_bytes: 40,
            wait_cut: false,
        };
        let version_2 = StreamReadPage {
            digest: [vec![2], vec![0; 16]].concat(),
            ..records.clone()
        };
        assert_eq!(
            refusal(page(version_2)),
            "The Stream marker has a digest of read 7 in a format that this Worker doesn't know"
        );
        let no_digest = StreamReadPage {
            digest: vec![],
            ..records.clone()
        };
        let no_records = StreamReadPage {
            digest: version_1,
            ..Default::default()
        };
        for disagree in [no_digest, no_records] {
            assert_eq!(
                refusal(page(disagree)),
                "The Stream marker has a page of read 7 whose Record count and digest disagree"
            );
        }
        let bytes_only = StreamReadPage {
            record_bytes: 40,
            ..Default::default()
        };
        assert_eq!(
            refusal(page(bytes_only)),
            "The Stream marker has a page of read 7 with no Records and 40 Record bytes"
        );
        let cut_records = StreamReadPage {
            wait_cut: true,
            ..records
        };
        assert_eq!(
            refusal(page(cut_records)),
            "The Stream marker has a page of read 7 with Records and a wait that the read time cut"
        );
    }

    // Each entry reads back with its Stream for any mix of Streams, pages, failures and offsets.
    // `sources` lists each Stream once, in the order of its first entry.
    #[test]
    fn a_read_marker_reads_back_as_its_entries() {
        let reasons: Vec<StreamErrorReason> = (0..)
            .map_while(|number| StreamErrorReason::try_from(number).ok())
            .collect();
        let streams = [("orders", "redis"), ("orders", ""), ("audit", "redis")];
        for seed in 0..300 {
            let mut rng = StdRng::seed_from_u64(seed);
            let reads: Vec<ReadEntry> = (0..rng.random_range(0..12))
                .map(|_| {
                    let (id, store) = streams[rng.random_range(0..streams.len())];
                    let result = match rng.random_range(0..4) {
                        0 => {
                            let reason = reasons[rng.random_range(0..reasons.len())];
                            ReadResult::Failure(StreamFailure {
                                reason: reason.as_str_name().to_string(),
                                message: "x".repeat(rng.random_range(0..5)),
                            })
                        }
                        1 => ReadResult::Empty,
                        2 => ReadResult::Cut,
                        _ => ReadResult::Page {
                            record_count: NonZeroU32::new(rng.random_range(1..=u32::MAX)).unwrap(),
                            digest: digest(rng.random()),
                            record_bytes: NonZeroU64::new(rng.random_range(1..=u64::MAX)).unwrap(),
                        },
                    };
                    let offset_len = rng.random_range(0..=16);
                    ReadEntry {
                        seq: rng.random(),
                        stream: StreamRef {
                            id: id.to_string(),
                            store: store.to_string(),
                        },
                        activation_index: rng.random(),
                        activation_sub_index: rng.random(),
                        after_offset: (0..offset_len).map(|_| rng.random()).collect(),
                        result,
                    }
                })
                .collect();
            let mut first_uses: Vec<(String, String)> = vec![];
            for entry in &reads {
                let stream = (entry.stream.id.clone(), entry.stream.store.clone());
                if !first_uses.contains(&stream) {
                    first_uses.push(stream);
                }
            }
            let marker = ReadMarker {
                reads,
                counts_earlier_tasks: rng.random(),
            };
            let data = encoded(STREAM_READ_MARKER_NAME, StreamMarker::Read(marker));
            let sources: Vec<(String, String)> = StreamReadMarkerData::decode(&data.data[..])
                .unwrap()
                .sources
                .into_iter()
                .map(|source| (source.stream_id, source.store))
                .collect();
            assert_eq!(sources, first_uses, "seed {seed}");
        }
    }

    // A busy reader writes a read marker for each Workflow Task, so each byte that an entry gains
    // adds up in History.
    #[test]
    fn a_read_marker_with_256_pages_on_2_streams_is_under_16_kib() {
        let reads = (1..=256)
            .map(|seq: u32| ReadEntry {
                seq,
                stream: StreamRef {
                    id: format!("orders-{}", seq % 2),
                    store: "redis".to_string(),
                },
                activation_index: u64::from(seq / 4),
                activation_sub_index: seq % 4,
                after_offset: [seq.to_be_bytes(); 4].concat(),
                result: ReadResult::Page {
                    record_count: NonZeroU32::new(256).unwrap(),
                    digest: digest([0xab; 16]),
                    record_bytes: NonZeroU64::new(16 << 20).unwrap(),
                },
            })
            .collect();
        let marker = StreamMarker::Read(ReadMarker {
            reads,
            counts_earlier_tasks: true,
        });
        let data = encoded(STREAM_READ_MARKER_NAME, marker);
        assert!(
            data.encoded_len() < 16 << 10,
            "{} bytes",
            data.encoded_len()
        );
    }
}
