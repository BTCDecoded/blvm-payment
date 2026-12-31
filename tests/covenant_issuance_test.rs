//! CTV issuance refuses unless this node reports CTV active.

#![cfg(all(feature = "bip70-http", feature = "ctv"))]

mod support;

use blvm_node::config::PaymentConfig;
use blvm_payment::engine::covenant::CovenantEngine;
use blvm_payment::engine::processor::PaymentProcessor;
use blvm_payment::engine::rpc::PaymentRpc;
use blvm_payment::engine::state_machine::PaymentStateMachine;
use blvm_protocol::payment::PaymentOutput;
use serde_json::json;
use std::sync::Arc;
use support::stub_node_api::MockNodeAPI;

fn merchant_outputs() -> Vec<PaymentOutput> {
    vec![PaymentOutput {
        script: vec![0x51, 0x87],
        amount: Some(100_000),
    }]
}

fn machine() -> (Arc<PaymentProcessor>, Arc<PaymentStateMachine>) {
    let processor =
        Arc::new(PaymentProcessor::new(PaymentConfig::default()).expect("payment processor"));
    let state_machine = Arc::new(PaymentStateMachine::new(processor.clone()));
    (processor, state_machine)
}

#[tokio::test]
async fn covenant_issuance_refuses_when_the_node_read_is_missing() {
    let (_processor, state_machine) = machine();
    let err = state_machine
        .create_payment_request(merchant_outputs(), None, true)
        .await
        .expect_err("missing CTV read must refuse issuance");
    assert!(
        err.to_string().contains("CTV payment context unavailable"),
        "{err}"
    );
}

#[tokio::test]
async fn covenant_issuance_refuses_when_ctv_is_inactive() {
    let (_processor, state_machine) = machine();
    state_machine.set_node_api(Arc::new(MockNodeAPI::inactive()));
    let err = state_machine
        .create_payment_request(merchant_outputs(), None, true)
        .await
        .expect_err("inactive CTV must refuse issuance");
    assert!(
        err.to_string().contains("CTV is not active on this node"),
        "{err}"
    );
}

#[tokio::test]
async fn covenant_issuance_returns_the_bare_script_and_customer_amount() {
    let (processor, state_machine) = machine();
    state_machine.set_node_api(Arc::new(MockNodeAPI::active()));
    let rpc = PaymentRpc::with_state_machine(state_machine.clone());
    let outputs = merchant_outputs();
    let response = rpc
        .create_payment_request(&json!([outputs, null, true]))
        .await
        .expect("active CTV issuance");

    let payment_id = response["payment_id"].as_str().expect("payment_id");
    let script = hex::decode(response["covenant_script"].as_str().expect("script")).unwrap();
    let hash = hex::decode(response["template_hash"].as_str().expect("hash")).unwrap();
    assert_eq!(script.len(), 34);
    let parsed = blvm_protocol::bip119::parse_bare_ctv_script(&script).unwrap();
    assert_eq!(&parsed[..], hash.as_slice());
    assert_eq!(response["version"], 2);
    assert_eq!(response["locktime"], 0);
    assert_eq!(response["input_count"], 1);
    assert_eq!(response["sequence"], 0xffffffffu32);
    assert_eq!(response["input_index"], 0);

    let spend_fee = CovenantEngine::spend_fee(&outputs, 100);
    assert_eq!(response["spend_fee"], spend_fee);
    assert_eq!(response["amount"], 100_000 + spend_fee);

    let stored = processor
        .get_payment_request(payment_id)
        .await
        .expect("stored request");
    assert_eq!(stored.payment_details.outputs.len(), 1);
    assert_eq!(stored.payment_details.outputs[0].script, script);
    assert_eq!(
        stored.payment_details.outputs[0].amount,
        Some(100_000 + spend_fee)
    );
}
