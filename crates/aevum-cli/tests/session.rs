use std::{
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Child, ChildStdin, ChildStdout, Command, ExitStatus, Stdio},
};

use base64::{Engine as _, engine::general_purpose::STANDARD as BASE64_STANDARD};
use serde_json::{Value, json};

struct SessionProcess {
    child: Child,
    input: Option<ChildStdin>,
    output: BufReader<ChildStdout>,
}

impl SessionProcess {
    fn start(project: &str) -> Self {
        Self::start_with_args(project, &[])
    }

    fn start_with_args(project: &str, extra_args: &[&str]) -> Self {
        let project_path = example(project);
        let mut child = Command::new(env!("CARGO_BIN_EXE_aevum"))
            .arg("session")
            .arg("--project")
            .arg(&project_path)
            .args(extra_args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .expect("Aevum session process should start");
        let input = child.stdin.take().expect("session stdin should be piped");
        let output = BufReader::new(child.stdout.take().expect("session stdout should be piped"));
        Self {
            child,
            input: Some(input),
            output,
        }
    }

    fn send(&mut self, request: &Value) {
        let input = self.input.as_mut().expect("session input is open");
        serde_json::to_writer(&mut *input, request).unwrap();
        input.write_all(b"\n").unwrap();
        input.flush().unwrap();
    }

    fn send_raw(&mut self, request: &[u8]) {
        let input = self.input.as_mut().expect("session input is open");
        input.write_all(request).unwrap();
        input.write_all(b"\n").unwrap();
        input.flush().unwrap();
    }

    fn receive(&mut self) -> Value {
        let mut line = String::new();
        let bytes = self.output.read_line(&mut line).unwrap();
        assert!(bytes > 0, "session should emit one response line");
        serde_json::from_str(&line).expect("session response should be JSON")
    }

    fn finish(mut self) -> ExitStatus {
        let _ = self.input.take();
        self.child.wait().unwrap()
    }
}

impl Drop for SessionProcess {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn example(path: &str) -> String {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples")
        .join(path)
        .to_string_lossy()
        .into_owned()
}

fn submit(request_id: &str) -> Value {
    json!({
        "protocol_version": 1,
        "request_id": request_id,
        "op": "submit",
        "outputs": {
            "text": [{
                "kind": "at",
                "time": {
                    "ticks": 0,
                    "timebase": {"numerator": 30, "denominator": 1}
                }
            }]
        },
        "expansion_limits": {
            "max_items_per_upstream_request": 16,
            "max_requests_per_node": 32,
            "max_total_requests": 64
        },
        "execution_limits": {
            "max_in_flight": 1,
            "max_cpu_threads": 1,
            "max_memory_bytes": 1048576
        }
    })
}

fn execution_id(response: &Value) -> String {
    response["result"]["execution_id"]
        .as_str()
        .expect("submit response should contain execution_id")
        .to_owned()
}

fn poll_until_complete(session: &mut SessionProcess, id: &str) -> Value {
    for attempt in 0..32 {
        session.send(&json!({
            "protocol_version": 1,
            "request_id": format!("poll-{attempt}"),
            "op": "poll",
            "execution_id": id
        }));
        let response = session.receive();
        assert!(response["ok"].as_bool().unwrap(), "{response}");
        if response["result"]["completed"] == true {
            return response;
        }
    }
    panic!("reference execution did not reach a terminal state within 32 polls");
}

fn poll_until_error(session: &mut SessionProcess, id: &str) -> Value {
    for attempt in 0..32 {
        session.send(&json!({
            "protocol_version": 1,
            "request_id": format!("poll-error-{attempt}"),
            "op": "poll",
            "execution_id": id
        }));
        let response = session.receive();
        if response["ok"] == false {
            return response;
        }
        assert_ne!(response["result"]["completed"], true);
    }
    panic!("reference execution did not reach the expected publication error within 32 polls");
}

#[test]
fn session_lists_fetches_reads_and_removes_artifacts() {
    let mut session = SessionProcess::start("reference-two-output-project.json");
    let mut request = submit("submit");
    request["outputs"]["text-copy"] = request["outputs"]["text"].clone();
    session.send(&request);
    let execution_id = execution_id(&session.receive());
    let completed = poll_until_complete(&mut session, &execution_id);
    assert_eq!(
        completed["result"]["terminal"]["artifact_ids"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "list-first",
        "op": "list_artifacts",
        "limit": 1
    }));
    let first_page = session.receive();
    assert!(first_page["ok"].as_bool().unwrap(), "{first_page}");
    assert_eq!(first_page["result"]["descriptors"].as_array().unwrap().len(), 1);
    let first_descriptor = first_page["result"]["descriptors"][0].clone();
    let first_id = first_descriptor["id"].as_str().unwrap().to_owned();
    let cursor = first_page["result"]["next_cursor"].as_str().unwrap().to_owned();
    assert_eq!(first_descriptor["media"]["kind"], "text");
    assert_eq!(first_descriptor["segments"][0]["cpu_readable"], true);
    assert!(!first_descriptor.to_string().contains("Aevum session"));

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "list-second",
        "op": "list_artifacts",
        "after": cursor,
        "limit": 1
    }));
    let second_page = session.receive();
    assert!(second_page["ok"].as_bool().unwrap(), "{second_page}");
    assert_eq!(second_page["result"]["descriptors"].as_array().unwrap().len(), 1);
    assert_eq!(second_page["result"]["next_cursor"], Value::Null);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "get-artifact",
        "op": "get_artifact",
        "artifact_id": first_id
    }));
    let fetched = session.receive();
    assert!(fetched["ok"].as_bool().unwrap(), "{fetched}");
    assert_eq!(fetched["result"]["descriptor"]["id"], first_id);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "read-artifact",
        "op": "read_segment",
        "artifact_id": first_id,
        "segment_index": 0,
        "offset": 0,
        "length": 13
    }));
    let read = session.receive();
    assert!(read["ok"].as_bool().unwrap(), "{read}");
    assert_eq!(read["result"]["encoding"], "base64");
    assert_eq!(read["result"]["length"], 13);
    assert_eq!(
        BASE64_STANDARD.decode(read["result"]["data"].as_str().unwrap()).unwrap(),
        b"Aevum session"
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "partial-range",
        "op": "read_segment",
        "artifact_id": first_id,
        "segment_index": 0,
        "offset": 5,
        "length": 1
    }));
    let partial = session.receive();
    assert!(partial["ok"].as_bool().unwrap(), "{partial}");
    assert_eq!(
        BASE64_STANDARD.decode(partial["result"]["data"].as_str().unwrap()).unwrap(),
        b" "
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "empty-range",
        "op": "read_segment",
        "artifact_id": first_id,
        "segment_index": 0,
        "offset": 13,
        "length": 0
    }));
    let empty = session.receive();
    assert!(empty["ok"].as_bool().unwrap(), "{empty}");
    assert_eq!(empty["result"]["data"], "");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "range-out-of-bounds",
        "op": "read_segment",
        "artifact_id": first_id,
        "segment_index": 0,
        "offset": 13,
        "length": 1
    }));
    assert_eq!(session.receive()["error"]["code"], "artifact_range_out_of_bounds");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "chunk-too-large",
        "op": "read_segment",
        "artifact_id": first_id,
        "segment_index": 0,
        "offset": 0,
        "length": 1048577
    }));
    assert_eq!(session.receive()["error"]["code"], "artifact_chunk_limit_exceeded");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "range-overflow",
        "op": "read_segment",
        "artifact_id": first_id,
        "segment_index": 0,
        "offset": u64::MAX,
        "length": 1
    }));
    assert_eq!(session.receive()["error"]["code"], "artifact_range_overflow");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "missing-segment",
        "op": "read_segment",
        "artifact_id": first_id,
        "segment_index": 1,
        "offset": 0,
        "length": 1
    }));
    assert_eq!(session.receive()["error"]["code"], "artifact_segment_not_found");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "remove-artifact",
        "op": "remove_artifact",
        "artifact_id": first_id
    }));
    let removed = session.receive();
    assert!(removed["ok"].as_bool().unwrap(), "{removed}");
    assert_eq!(removed["result"]["removed"], true);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "get-removed-artifact",
        "op": "get_artifact",
        "artifact_id": first_id
    }));
    assert_eq!(session.receive()["error"]["code"], "artifact_not_found");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "inspect-execution",
        "op": "inspect",
        "execution_id": execution_id
    }));
    assert!(session.receive()["ok"].as_bool().unwrap());

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "remove-execution",
        "op": "remove",
        "execution_id": execution_id
    }));
    let removed_execution = session.receive();
    assert!(removed_execution["ok"].as_bool().unwrap(), "{removed_execution}");
    assert_eq!(removed_execution["result"]["artifacts_removed"], 1);
    assert!(session.finish().success());
}

#[test]
fn artifact_operations_reject_missing_fields_and_invalid_page_limits() {
    let mut session = SessionProcess::start("reference-text-project.json");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "zero-page",
        "op": "list_artifacts",
        "limit": 0
    }));
    assert_eq!(session.receive()["error"]["code"], "invalid_artifact_page_limit");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "oversized-page",
        "op": "list_artifacts",
        "limit": 65
    }));
    assert_eq!(
        session.receive()["error"]["code"],
        "artifact_page_limit_exceeded"
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "invalid-cursor",
        "op": "list_artifacts",
        "after": "artifact:unknown:0:0",
        "limit": 1
    }));
    assert_eq!(
        session.receive()["error"]["code"],
        "artifact_cursor_not_found"
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "missing-id",
        "op": "get_artifact"
    }));
    assert_eq!(session.receive()["error"]["code"], "artifact_id_required");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "missing-length",
        "op": "read_segment",
        "artifact_id": "artifact:unknown:0:0",
        "segment_index": 0,
        "offset": 0
    }));
    assert_eq!(session.receive()["error"]["code"], "artifact_length_required");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "unknown-artifact",
        "op": "remove_artifact",
        "artifact_id": "artifact:unknown:0:0"
    }));
    assert_eq!(session.receive()["error"]["code"], "artifact_not_found");
    assert!(session.finish().success());
}
#[test]
fn oversized_request_line_is_rejected_without_terminating_the_session() {
    let mut session = SessionProcess::start("reference-text-project.json");
    let oversized = vec![b' '; 1024 * 1024 + 1];
    session.send_raw(&oversized);
    let rejected = session.receive();
    assert_eq!(rejected["error"]["code"], "request_too_large");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "after-oversized",
        "op": "unknown"
    }));
    assert_eq!(session.receive()["error"]["code"], "unknown_operation");
    assert!(session.finish().success());
}

#[test]
fn one_session_submits_inspects_polls_and_removes_execution() {
    let mut session = SessionProcess::start("reference-text-project.json");

    session.send_raw(b"{");
    let malformed = session.receive();
    assert_eq!(malformed["error"]["code"], "invalid_json");
    assert!(malformed["request_id"].is_null());

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "unknown",
        "op": "not_an_operation"
    }));
    let unknown = session.receive();
    assert_eq!(unknown["error"]["code"], "unknown_operation");
    assert_eq!(unknown["request_id"], "unknown");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "invalid-submit",
        "op": "submit"
    }));
    assert_eq!(
        session.receive()["error"]["code"],
        "execution_outputs_required"
    );

    session.send(&submit("submit"));
    let submitted = session.receive();
    assert!(submitted["ok"].as_bool().unwrap(), "{submitted}");
    let id = execution_id(&submitted);
    assert_eq!(submitted["result"]["snapshot"]["state"], "accepted");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "inspect",
        "op": "inspect",
        "execution_id": id
    }));
    let inspected = session.receive();
    assert!(inspected["ok"].as_bool().unwrap());
    assert_eq!(inspected["result"]["snapshot"]["id"], id);

    session.send(&submit("second-submit"));
    let rejected = session.receive();
    assert_eq!(rejected["error"]["code"], "execution_active_limit_exceeded");

    let completed = poll_until_complete(&mut session, &id);
    assert_eq!(
        completed["result"]["terminal"]["execution_state"],
        "succeeded"
    );
    assert_eq!(
        completed["result"]["terminal"]["artifact_ids"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        completed["result"]["terminal"]["requests"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "poll-again",
        "op": "poll",
        "execution_id": id
    }));
    let transferred = session.receive();
    assert_eq!(transferred["result"]["result_transferred"], true);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "remove",
        "op": "remove",
        "execution_id": id
    }));
    let removed = session.receive();
    assert!(removed["ok"].as_bool().unwrap());
    assert_eq!(removed["result"]["removed"], true);
    assert_eq!(removed["result"]["artifacts_removed"], 1);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "inspect-removed",
        "op": "inspect",
        "execution_id": id
    }));
    assert_eq!(session.receive()["error"]["code"], "execution_not_found");
    assert!(session.finish().success());
}

#[test]
fn cancellation_before_first_poll_is_reported_without_artifacts() {
    let mut session = SessionProcess::start("reference-text-project.json");
    session.send(&submit("submit"));
    let submitted = session.receive();
    let id = execution_id(&submitted);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "cancel",
        "op": "cancel",
        "execution_id": id
    }));
    assert_eq!(session.receive()["result"]["accepted"], true);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "cancel-again",
        "op": "cancel",
        "execution_id": id
    }));
    assert_eq!(session.receive()["result"]["accepted"], false);

    let completed = poll_until_complete(&mut session, &id);
    assert_eq!(
        completed["result"]["terminal"]["execution_state"],
        "cancelled"
    );
    assert!(
        completed["result"]["terminal"]["artifact_ids"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "remove",
        "op": "remove",
        "execution_id": id
    }));
    assert_eq!(session.receive()["result"]["artifacts_removed"], 0);
    assert!(session.finish().success());
}

#[test]
fn unsupported_request_kind_becomes_a_terminal_failure() {
    let mut session = SessionProcess::start("reference-timecode-project.json");
    session.send(&json!({
        "protocol_version": 1,
        "request_id": "submit-stream",
        "op": "submit",
        "outputs": {
            "time": [{
                "kind": "stream",
                "start": null,
                "end": null,
                "max_items": 1
            }]
        },
        "expansion_limits": {
            "max_items_per_upstream_request": 16,
            "max_requests_per_node": 32,
            "max_total_requests": 64
        },
        "execution_limits": {
            "max_in_flight": 1,
            "max_cpu_threads": 1,
            "max_memory_bytes": 1048576
        }
    }));
    let submitted = session.receive();
    assert!(submitted["ok"].as_bool().unwrap(), "{submitted}");
    let id = execution_id(&submitted);

    let completed = poll_until_complete(&mut session, &id);
    assert_eq!(completed["result"]["terminal"]["execution_state"], "failed");
    assert_eq!(
        completed["result"]["terminal"]["diagnostics"][0]["code"],
        "unsupported_evaluation_request"
    );
    assert!(
        completed["result"]["terminal"]["artifact_ids"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(session.finish().success());
}

#[test]
fn pending_result_is_preserved_until_store_capacity_is_freed() {
    let mut session =
        SessionProcess::start_with_args("reference-text-project.json", &["--max-artifacts", "1"]);

    session.send(&submit("first"));
    let first_id = execution_id(&session.receive());
    let first_result = poll_until_complete(&mut session, &first_id);
    assert_eq!(
        first_result["result"]["terminal"]["execution_state"],
        "succeeded"
    );

    session.send(&submit("second"));
    let second_id = execution_id(&session.receive());
    let rejected = poll_until_error(&mut session, &second_id);
    assert_eq!(rejected["error"]["code"], "artifact_count_limit_exceeded");
    assert_eq!(rejected["error"]["result_discarded"], false);

    session.send(&submit("blocked"));
    assert_eq!(
        session.receive()["error"]["code"],
        "execution_result_pending_publication"
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "remove-first",
        "op": "remove",
        "execution_id": first_id
    }));
    assert_eq!(session.receive()["result"]["artifacts_removed"], 1);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "publish-second",
        "op": "publish"
    }));
    let published = session.receive();
    assert!(published["ok"].as_bool().unwrap(), "{published}");
    assert_eq!(
        published["result"]["terminal"]["artifact_ids"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "remove-second",
        "op": "remove",
        "execution_id": second_id
    }));
    assert_eq!(session.receive()["result"]["artifacts_removed"], 1);
    assert!(session.finish().success());
}

#[test]
fn oversized_pending_result_is_explicitly_discarded() {
    let mut session = SessionProcess::start_with_args(
        "reference-text-project.json",
        &["--max-retained-bytes", "1"],
    );
    session.send(&submit("submit"));
    let id = execution_id(&session.receive());

    let rejected = poll_until_error(&mut session, &id);
    assert_eq!(
        rejected["error"]["code"],
        "artifact_pending_result_limit_exceeded"
    );
    assert_eq!(rejected["error"]["result_discarded"], true);
    assert_eq!(rejected["error"]["details"]["execution_state"], "succeeded");
    assert_eq!(
        rejected["error"]["details"]["requests"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(
        rejected["error"]["details"]["diagnostics"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "inspect",
        "op": "inspect",
        "execution_id": id
    }));
    assert_eq!(
        session.receive()["result"]["result_pending_publication"],
        false
    );
    assert!(session.finish().success());
}

#[test]
fn pending_result_artifact_count_limit_is_enforced() {
    let mut session = SessionProcess::start_with_args(
        "reference-two-output-project.json",
        &["--max-artifacts", "1"],
    );
    let mut request = submit("two-outputs");
    request["outputs"]["text-copy"] = request["outputs"]["text"].clone();
    session.send(&request);
    let id = execution_id(&session.receive());

    let rejected = poll_until_error(&mut session, &id);
    assert_eq!(
        rejected["error"]["code"],
        "artifact_pending_result_count_limit_exceeded"
    );
    assert_eq!(rejected["error"]["result_discarded"], true);
    assert_eq!(rejected["error"]["details"]["execution_state"], "succeeded");
    assert_eq!(
        rejected["error"]["details"]["artifact_ids"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        rejected["error"]["details"]["requests"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    assert!(session.finish().success());
}

#[test]
fn explicit_pending_result_discard_returns_terminal_metadata() {
    let mut session =
        SessionProcess::start_with_args("reference-text-project.json", &["--max-artifacts", "1"]);

    session.send(&submit("first"));
    let first_id = execution_id(&session.receive());
    poll_until_complete(&mut session, &first_id);

    session.send(&submit("second"));
    let second_id = execution_id(&session.receive());
    let rejected = poll_until_error(&mut session, &second_id);
    assert_eq!(rejected["error"]["result_discarded"], false);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "discard-second",
        "op": "discard_result",
        "execution_id": second_id
    }));
    let discarded = session.receive();
    assert_eq!(discarded["result"]["discarded"], true);
    assert_eq!(
        discarded["result"]["terminal"]["execution_state"],
        "succeeded"
    );
    assert_eq!(
        discarded["result"]["terminal"]["requests"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert!(session.finish().success());
}

#[test]
fn retained_execution_registry_rejects_the_sixty_fifth_record() {
    let mut session = SessionProcess::start("reference-text-project.json");

    for index in 0..64 {
        session.send(&submit(&format!("submit-{index}")));
        let id = execution_id(&session.receive());
        let completed = poll_until_complete(&mut session, &id);
        assert_eq!(
            completed["result"]["terminal"]["execution_state"],
            "succeeded"
        );
    }

    session.send(&submit("submit-over-limit"));
    let rejected = session.receive();
    assert_eq!(rejected["error"]["code"], "execution_registry_full");
    assert!(session.finish().success());
}

#[test]
fn end_of_input_cancels_and_drops_active_process_local_work() {
    let mut session = SessionProcess::start("reference-text-project.json");
    session.send(&submit("submit"));
    assert!(session.receive()["ok"].as_bool().unwrap());
    assert!(session.finish().success());
}
