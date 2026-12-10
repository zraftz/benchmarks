use super::*;

fn config(options: serde_json::Value) -> Config {
    let mut value = serde_json::json!({
        "id": 1,
        "cluster": "adapter-controls",
        "client": "127.0.0.1:7001",
        "peer": "127.0.0.1:8001",
        "peers": {"1": "127.0.0.1:8001", "2": "127.0.0.1:8002", "3": "127.0.0.1:8003"},
        "data_dir": "."
    });
    value
        .as_object_mut()
        .unwrap()
        .extend(options.as_object().unwrap().clone());
    serde_json::from_value(value).unwrap()
}

#[test]
fn common_baseline_is_accepted_by_all_adapters() {
    let config = config(serde_json::json!({}));
    for implementation in ["rafter", "raft-rs", "openraft"] {
        config.validate_adapter(implementation).unwrap();
        let settings = config.adapter_settings(implementation);
        assert_eq!(settings["client_capacity"], 4032);
        assert_eq!(settings["client_timeout_ms"], 10_000);
        assert_eq!(settings["heartbeat_ms"], 100);
        assert_eq!(
            settings["election_timeout_ms"],
            serde_json::json!([1000, 2000])
        );
    }
}

#[test]
fn unsupported_controls_cannot_silently_produce_mislabeled_results() {
    for implementation in ["raft-rs", "openraft"] {
        for option in [
            serde_json::json!({"peer_batch_size": 2}),
            serde_json::json!({"pipelined_durability": true}),
            serde_json::json!({"combine_peer_proposals": true}),
            serde_json::json!({"durable_completion_priority": true}),
            serde_json::json!({"snapshot_interval_entries": 100}),
            serde_json::json!({"application_checkpoint_bytes": 1}),
            serde_json::json!({"wal_reclamation_bytes": 1}),
        ] {
            assert!(
                config(option.clone())
                    .validate_adapter(implementation)
                    .is_err(),
                "{implementation} silently accepted {option}"
            );
        }
    }
    for option in [
        serde_json::json!({"ordered_apply": true}),
        serde_json::json!({"peer_message_stream": true}),
        serde_json::json!({"max_inflight_appends": 1}),
    ] {
        assert!(
            config(option.clone()).validate_adapter("openraft").is_err(),
            "OpenRaft silently accepted {option}"
        );
    }
    let asynchronous = config(serde_json::json!({"openraft_async_flush": true}));
    assert!(asynchronous.validate_adapter("rafter").is_err());
    assert!(asynchronous.validate_adapter("raft-rs").is_err());
    asynchronous.validate_adapter("openraft").unwrap();
    for implementation in ["rafter", "raft-rs", "openraft"] {
        assert!(config(serde_json::json!({"max_speculative_proposals": 2}))
            .validate_adapter(implementation)
            .is_err());
    }
}

#[test]
fn effective_settings_do_not_invent_equivalent_openraft_controls() {
    let config = config(serde_json::json!({}));
    let openraft = config.adapter_settings("openraft");
    assert!(openraft["proposal_batch_entries"].is_null());
    assert!(openraft["append_batch_bytes"].is_null());
    assert!(openraft["max_inflight_appends"].is_null());
    assert!(openraft["max_inflight_bytes"].is_null());
    assert_eq!(openraft["append_batch_entries"], 64);
    for implementation in ["rafter", "raft-rs"] {
        let settings = config.adapter_settings(implementation);
        assert!(settings["append_batch_entries"].is_null());
        assert_eq!(settings["append_batch_bytes"], 512 * 1024);
        assert_eq!(settings["max_inflight_appends"], 8);
    }
}

#[test]
fn tiny_admission_budgets_still_allow_client_progress() {
    for capacity in [1, 2, 3, 4, 64, 4096, 65536] {
        let config = config(serde_json::json!({"capacity": capacity}));
        assert!(config.client_capacity() > 0);
        assert!(config.client_capacity() <= capacity);
        if capacity > 1 {
            assert!(config.client_capacity() < capacity);
        }
    }
}

#[test]
fn rafter_append_window_can_hold_the_byte_budget_fixed() {
    let settings = config(serde_json::json!({
        "max_inflight_appends": 32,
        "max_inflight_bytes": 4 * 1024 * 1024,
    }));
    settings.validate_adapter("rafter").unwrap();
    assert_eq!(
        settings.adapter_settings("rafter")["max_inflight_bytes"],
        4 * 1024 * 1024
    );
    assert!(settings.validate_adapter("raft-rs").is_err());
    assert!(settings.validate_adapter("openraft").is_err());
    assert!(
        config(serde_json::json!({"max_inflight_bytes": APPEND_BYTES - 1}))
            .validate_adapter("rafter")
            .is_err()
    );
}
