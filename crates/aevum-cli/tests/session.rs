use std::{
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Child, ChildStdin, ChildStdout, Command, ExitStatus, Stdio},
};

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
    assert_eq!(
        rejected["error"]["details"]["execution_state"],
        "succeeded"
    );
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
