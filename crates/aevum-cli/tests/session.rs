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
fn process_resource_limits_are_configurable_and_inspectable() {
    let mut session = SessionProcess::start_with_args(
        "reference-text-project.json",
        &[
            "--max-process-in-flight",
            "3",
            "--max-process-cpu-threads",
            "5",
            "--max-process-memory-bytes",
            "2097152",
            "--max-registered-executions",
            "7",
        ],
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "resources-initial",
        "op": "inspect_resources"
    }));
    let initial = session.receive();
    assert!(initial["ok"].as_bool().unwrap(), "{initial}");
    let resources = &initial["result"]["resources"];
    assert_eq!(resources["limits"]["max_in_flight"], 3);
    assert_eq!(resources["limits"]["max_cpu_threads"], 5);
    assert_eq!(resources["limits"]["max_memory_bytes"], 2_097_152);
    assert_eq!(resources["limits"]["max_registered_executions"], 7);
    assert_eq!(resources["reserved"]["in_flight"], 0);
    assert_eq!(resources["reserved"]["cpu_threads"], 0);
    assert_eq!(resources["reserved"]["memory_bytes"], 0);
    assert_eq!(
        resources["peak_reserved"],
        json!({"in_flight": 0, "cpu_threads": 0, "memory_bytes": 0})
    );
    assert_eq!(resources["available"]["in_flight"], 3);
    assert_eq!(resources["available"]["cpu_threads"], 5);
    assert_eq!(resources["available"]["memory_bytes"], 2_097_152);
    assert_eq!(resources["waiting_executions"], 0);
    assert_eq!(resources["registered_executions"], 0);

    session.send(&submit("submit-under-process-budget"));
    let id = execution_id(&session.receive());
    session.send(&json!({
        "protocol_version": 1,
        "request_id": "resources-registered",
        "op": "inspect_resources"
    }));
    let registered = session.receive();
    assert_eq!(
        registered["result"]["resources"]["registered_executions"],
        1
    );

    let completed = poll_until_complete(&mut session, &id);
    assert_eq!(
        completed["result"]["terminal"]["execution_state"],
        "succeeded"
    );
    let execution_peak = &completed["result"]["snapshot"]["resources"]["peak"];
    assert!(execution_peak["in_flight"].as_u64().unwrap() >= 1);
    assert!(execution_peak["cpu_threads"].as_u64().unwrap() >= 1);
    session.send(&json!({
        "protocol_version": 1,
        "request_id": "resources-terminal",
        "op": "inspect_resources"
    }));
    let terminal = session.receive();
    assert_eq!(terminal["result"]["resources"]["registered_executions"], 0);
    assert_eq!(
        terminal["result"]["resources"]["reserved"],
        json!({"in_flight": 0, "cpu_threads": 0, "memory_bytes": 0})
    );
    let peak = &terminal["result"]["resources"]["peak_reserved"];
    assert!(peak["in_flight"].as_u64().unwrap() >= 1);
    assert!(peak["cpu_threads"].as_u64().unwrap() >= 1);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "resources-unexpected-execution",
        "op": "inspect_resources",
        "execution_id": id
    }));
    assert_eq!(
        session.receive()["error"]["code"],
        "unexpected_request_fields"
    );
    assert!(session.finish().success());
}

#[test]
fn cache_snapshot_is_inspectable_and_store_scoped() {
    let mut session = SessionProcess::start("reference-text-project.json");
    session.send(&json!({
        "protocol_version": 1,
        "request_id": "cache-initial",
        "op": "inspect_cache"
    }));
    let response = session.receive();
    assert!(response["ok"].as_bool().unwrap(), "{response}");
    let cache = &response["result"]["cache"];
    assert_eq!(cache["schema_version"], 1);
    assert_eq!(cache["scope"], "shared_store");
    assert_eq!(cache["limits"]["max_entries"], 512);
    assert_eq!(cache["limits"]["max_retained_bytes"], 536_870_912);
    assert_eq!(cache["stats"]["hits"], 0);
    assert_eq!(cache["stats"]["misses"], 0);
    assert_eq!(cache["stats"]["insertions"], 0);
    assert_eq!(cache["stats"]["entries"], 0);
    assert_eq!(cache["stats"]["retained_bytes"], 0);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "cache-unexpected-execution",
        "op": "inspect_cache",
        "execution_id": "exec-invalid"
    }));
    assert_eq!(
        session.receive()["error"]["code"],
        "unexpected_request_fields"
    );
    assert!(session.finish().success());
}

#[test]
fn default_process_resource_limits_are_finite_and_reported() {
    let mut session = SessionProcess::start("reference-text-project.json");
    session.send(&json!({
        "protocol_version": 1,
        "request_id": "default-resources",
        "op": "inspect_resources"
    }));
    let response = session.receive();
    assert!(response["ok"].as_bool().unwrap(), "{response}");
    let limits = &response["result"]["resources"]["limits"];
    assert!(limits["max_in_flight"].as_u64().unwrap() > 0);
    assert!(limits["max_cpu_threads"].as_u64().unwrap() > 0);
    assert_eq!(limits["max_memory_bytes"], 4_294_967_296u64);
    assert_eq!(limits["max_registered_executions"], 64);
    assert!(session.finish().success());
}

#[test]
fn nonzero_process_limits_are_validated_and_zero_memory_is_allowed() {
    let session = SessionProcess::start_with_args(
        "reference-text-project.json",
        &["--max-process-in-flight", "0"],
    );
    let mut session = session;
    let response = session.receive();
    assert_eq!(response["error"]["code"], "invalid_invocation");
    assert_eq!(session.finish().code(), Some(2));

    let mut zero_memory = SessionProcess::start_with_args(
        "reference-text-project.json",
        &["--max-process-memory-bytes", "0"],
    );
    zero_memory.send(&json!({
        "protocol_version": 1,
        "request_id": "zero-memory",
        "op": "inspect_resources"
    }));
    let response = zero_memory.receive();
    assert!(response["ok"].as_bool().unwrap(), "{response}");
    assert_eq!(
        response["result"]["resources"]["limits"]["max_memory_bytes"],
        0
    );
    assert!(zero_memory.finish().success());
}

#[test]
fn process_resource_snapshot_tracks_cancellation_and_kernel_failure() {
    let mut cancelled = SessionProcess::start("reference-text-project.json");
    cancelled.send(&submit("submit-cancelled"));
    let cancelled_id = execution_id(&cancelled.receive());
    cancelled.send(&json!({
        "protocol_version": 1,
        "request_id": "cancel",
        "op": "cancel",
        "execution_id": cancelled_id
    }));
    assert_eq!(cancelled.receive()["result"]["accepted"], true);
    cancelled.send(&json!({
        "protocol_version": 1,
        "request_id": "resources-before-cancel-poll",
        "op": "inspect_resources"
    }));
    assert_eq!(
        cancelled.receive()["result"]["resources"]["registered_executions"],
        1
    );
    let terminal = poll_until_complete(&mut cancelled, &cancelled_id);
    assert_eq!(
        terminal["result"]["terminal"]["execution_state"],
        "cancelled"
    );
    cancelled.send(&json!({
        "protocol_version": 1,
        "request_id": "resources-after-cancel",
        "op": "inspect_resources"
    }));
    let resources = cancelled.receive()["result"]["resources"].clone();
    assert_eq!(resources["registered_executions"], 0);
    assert_eq!(resources["reserved"]["in_flight"], 0);
    assert_eq!(resources["reserved"]["cpu_threads"], 0);
    assert_eq!(resources["reserved"]["memory_bytes"], 0);
    assert!(cancelled.finish().success());

    let mut failed = SessionProcess::start("reference-timecode-project.json");
    failed.send(&json!({
        "protocol_version": 1,
        "request_id": "submit-failing",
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
    let failed_id = execution_id(&failed.receive());
    let terminal = poll_until_complete(&mut failed, &failed_id);
    assert_eq!(terminal["result"]["terminal"]["execution_state"], "failed");
    failed.send(&json!({
        "protocol_version": 1,
        "request_id": "resources-after-failure",
        "op": "inspect_resources"
    }));
    let resources = failed.receive()["result"]["resources"].clone();
    assert_eq!(resources["registered_executions"], 0);
    assert_eq!(resources["reserved"]["in_flight"], 0);
    assert_eq!(resources["reserved"]["cpu_threads"], 0);
    assert_eq!(resources["reserved"]["memory_bytes"], 0);
    assert!(failed.finish().success());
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
        "request_id": "resources-after-publication",
        "op": "inspect_resources"
    }));
    let resources = session.receive()["result"]["resources"].clone();
    assert_eq!(resources["registered_executions"], 0);
    assert_eq!(resources["reserved"]["in_flight"], 0);
    assert_eq!(resources["reserved"]["cpu_threads"], 0);
    assert_eq!(resources["reserved"]["memory_bytes"], 0);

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

#[test]
fn session_lists_describes_reads_and_removes_artifacts() {
    let mut session = SessionProcess::start("reference-text-project.json");
    session.send(&submit("submit-artifact"));
    let id = execution_id(&session.receive());
    let completed = poll_until_complete(&mut session, &id);
    assert_eq!(
        completed["result"]["terminal"]["artifact_ids"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "list-artifacts",
        "op": "list_artifacts",
        "limit": 1
    }));
    let page = session.receive();
    assert!(page["ok"].as_bool().unwrap(), "{page}");
    let descriptors = page["result"]["page"]["descriptors"].as_array().unwrap();
    assert_eq!(descriptors.len(), 1);
    assert!(page["result"]["page"]["next_cursor"].is_null());
    let artifact_id = descriptors[0]["id"].as_str().unwrap().to_owned();

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "get-artifact",
        "op": "get_artifact",
        "artifact_id": artifact_id
    }));
    let descriptor = session.receive();
    assert!(descriptor["ok"].as_bool().unwrap(), "{descriptor}");
    assert_eq!(descriptor["result"]["descriptor"]["id"], artifact_id);
    assert_eq!(descriptor["result"]["descriptor"]["media"]["kind"], "text");
    assert!(descriptor["result"]["descriptor"].get("data").is_none());

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "read-full-text",
        "op": "read_artifact_range",
        "artifact_id": artifact_id,
        "segment_index": 0,
        "offset": 0,
        "length": 13
    }));
    let full_text = session.receive();
    assert!(full_text["ok"].as_bool().unwrap(), "{full_text}");
    assert_eq!(full_text["result"]["encoding"], "base64");
    assert_eq!(full_text["result"]["data"], "QWV2dW0gc2Vzc2lvbg==");
    assert_eq!(full_text["result"]["length"], 13);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "read-text-range",
        "op": "read_artifact_range",
        "artifact_id": artifact_id,
        "segment_index": 0,
        "offset": 1,
        "length": 3
    }));
    assert_eq!(session.receive()["result"]["data"], "ZXZ1");

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "remove-artifact",
        "op": "remove_artifact",
        "artifact_id": artifact_id
    }));
    let removed = session.receive();
    assert!(removed["ok"].as_bool().unwrap(), "{removed}");
    assert_eq!(removed["result"]["retained_artifacts"], 0);
    assert_eq!(removed["result"]["retained_bytes"], 0);

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "inspect-after-artifact-removal",
        "op": "inspect",
        "execution_id": id
    }));
    assert!(session.receive()["ok"].as_bool().unwrap());

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "get-removed-artifact",
        "op": "get_artifact",
        "artifact_id": artifact_id
    }));
    assert_eq!(session.receive()["error"]["code"], "artifact_not_found");
    assert!(session.finish().success());
}

#[test]
fn artifact_descriptor_pages_use_a_stable_cursor() {
    let mut session = SessionProcess::start("reference-two-output-project.json");
    let mut request = submit("submit-two-artifacts");
    request["outputs"]["text-copy"] = request["outputs"]["text"].clone();
    session.send(&request);
    let id = execution_id(&session.receive());
    let completed = poll_until_complete(&mut session, &id);
    assert_eq!(
        completed["result"]["terminal"]["artifact_ids"]
            .as_array()
            .unwrap()
            .len(),
        2
    );

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "first-page",
        "op": "list_artifacts",
        "limit": 1
    }));
    let first = session.receive();
    let first_descriptors = first["result"]["page"]["descriptors"].as_array().unwrap();
    assert_eq!(first_descriptors.len(), 1);
    let cursor = first["result"]["page"]["next_cursor"]
        .as_str()
        .unwrap()
        .to_owned();

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "second-page",
        "op": "list_artifacts",
        "cursor": cursor,
        "limit": 1
    }));
    let second = session.receive();
    let second_descriptors = second["result"]["page"]["descriptors"].as_array().unwrap();
    assert_eq!(second_descriptors.len(), 1);
    assert!(second["result"]["page"]["next_cursor"].is_null());
    assert_ne!(first_descriptors[0]["id"], second_descriptors[0]["id"]);
    assert!(session.finish().success());
}

#[test]
fn artifact_range_errors_are_stable_and_bounded() {
    let mut session = SessionProcess::start("reference-text-project.json");
    session.send(&submit("submit-range-errors"));
    let id = execution_id(&session.receive());
    poll_until_complete(&mut session, &id);
    session.send(&json!({
        "protocol_version": 1,
        "request_id": "list",
        "op": "list_artifacts"
    }));
    let artifact_id = session.receive()["result"]["page"]["descriptors"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();

    for (index, (limit, expected)) in [
        (0, "invalid_artifact_page_limit"),
        (65, "artifact_page_limit_exceeded"),
    ]
    .into_iter()
    .enumerate()
    {
        session.send(&json!({
            "protocol_version": 1,
            "request_id": format!("page-limit-{index}"),
            "op": "list_artifacts",
            "limit": limit
        }));
        assert_eq!(session.receive()["error"]["code"], expected);
    }
    session.send(&json!({
        "protocol_version": 1,
        "request_id": "unknown-cursor",
        "op": "list_artifacts",
        "cursor": "missing",
        "limit": 1
    }));
    assert_eq!(
        session.receive()["error"]["code"],
        "artifact_cursor_not_found"
    );

    let cases = [
        (json!("missing"), 0, 0, 0, "artifact_not_found"),
        (json!(artifact_id), 1, 0, 1, "artifact_segment_not_found"),
        (json!(artifact_id), 0, 13, 1, "artifact_range_out_of_bounds"),
        (
            json!(artifact_id),
            0,
            u64::MAX,
            1,
            "artifact_range_overflow",
        ),
        (
            json!(artifact_id),
            0,
            0,
            1_048_577,
            "artifact_chunk_limit_exceeded",
        ),
    ];
    for (index, (artifact_id, segment_index, offset, length, expected)) in
        cases.into_iter().enumerate()
    {
        session.send(&json!({
            "protocol_version": 1,
            "request_id": format!("range-error-{index}"),
            "op": "read_artifact_range",
            "artifact_id": artifact_id,
            "segment_index": segment_index,
            "offset": offset,
            "length": length
        }));
        assert_eq!(session.receive()["error"]["code"], expected);
    }

    session.send(&json!({
        "protocol_version": 1,
        "request_id": "zero-length-at-end",
        "op": "read_artifact_range",
        "artifact_id": artifact_id,
        "segment_index": 0,
        "offset": 13,
        "length": 0
    }));
    let empty = session.receive();
    assert!(empty["ok"].as_bool().unwrap(), "{empty}");
    assert_eq!(empty["result"]["data"], "");
    assert_eq!(empty["result"]["length"], 0);
    assert!(session.finish().success());
}
