//! The id of a topic, which tells a topic from another one that took its name. `librdkafka` knows
//! it, but its wrapper does not pass it on.
#![allow(unsafe_code)]

use rdkafka::bindings::*;
use rdkafka::types::RDKafkaErrorCode;
use std::ffi::{c_char, c_int, CStr, CString};
use std::time::Duration;

/// What a server answers that has no such ids.
const NONE: &str = "AAAAAAAAAAAAAAAAAAAAAA";

/// The ids of topics that exist, in the same order. `None` if the server has no ids.
///
/// # Safety
///
/// `client` must be a client that lives until this returns.
pub unsafe fn topic_ids(
    client: *mut rd_kafka_t,
    topics: &[String],
    timeout: Duration,
) -> Result<Vec<Option<String>>, RDKafkaErrorCode> {
    let failed = RDKafkaErrorCode::InvalidTopic;
    let names: Result<Vec<_>, _> = topics.iter().map(|t| CString::new(t.as_str())).collect();
    let names = names.map_err(|_| failed)?;
    let mut pointers: Vec<*const c_char> = names.iter().map(|n| n.as_ptr()).collect();
    let millis = timeout.as_millis() as c_int;
    // Everything made here is given back here, and nothing of it is used after that.
    unsafe {
        let queue = rd_kafka_queue_new(client);
        let of = rd_kafka_TopicCollection_of_topic_names(pointers.as_mut_ptr(), pointers.len());
        let what = rd_kafka_admin_op_t::RD_KAFKA_ADMIN_OP_DESCRIBETOPICS;
        let options = rd_kafka_AdminOptions_new(client, what);
        let mut why = [0 as c_char; 256];
        rd_kafka_AdminOptions_set_request_timeout(options, millis, why.as_mut_ptr(), why.len());
        rd_kafka_DescribeTopics(client, of, options, queue);
        let event = rd_kafka_queue_poll(queue, millis);
        let ids = if event.is_null() {
            Err(RDKafkaErrorCode::OperationTimedOut)
        } else {
            read(event, topics)
        };
        if !event.is_null() {
            rd_kafka_event_destroy(event);
        }
        rd_kafka_AdminOptions_destroy(options);
        rd_kafka_TopicCollection_destroy(of);
        rd_kafka_queue_destroy(queue);
        ids
    }
}

unsafe fn read(
    event: *mut rd_kafka_event_t,
    topics: &[String],
) -> Result<Vec<Option<String>>, RDKafkaErrorCode> {
    let ok = |e: rd_kafka_resp_err_t| match RDKafkaErrorCode::from(e) {
        RDKafkaErrorCode::NoError => Ok(()),
        code => Err(code),
    };
    let text = |p: *const c_char| unsafe { CStr::from_ptr(p) }.to_string_lossy().into_owned();
    unsafe {
        ok(rd_kafka_event_error(event))?;
        let result = rd_kafka_event_DescribeTopics_result(event);
        let mut count = 0;
        let all = rd_kafka_DescribeTopics_result_topics(result, &mut count);
        let mut found = vec![None; topics.len()];
        for i in 0..count {
            let one = *all.add(i);
            ok(rd_kafka_error_code(rd_kafka_TopicDescription_error(one)))?;
            let name = text(rd_kafka_TopicDescription_name(one));
            let id = text(rd_kafka_Uuid_base64str(rd_kafka_TopicDescription_topic_id(one)));
            for (found, _) in found.iter_mut().zip(topics).filter(|(_, t)| **t == name) {
                *found = (!id.starts_with(NONE)).then(|| id.clone());
            }
        }
        Ok(found)
    }
}
