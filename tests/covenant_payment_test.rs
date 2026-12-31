//! Funded-output verify for a stored CTV payment request.

#![cfg(all(feature = "bip70-http", feature = "ctv"))]

use blvm_node::config::PaymentConfig;
use blvm_node::{OutPoint, UTXO};
use blvm_payment::engine::processor::PaymentProcessor;
use blvm_payment::engine::rpc::PaymentRpc;
use blvm_payment::engine::state_machine::{PaymentState, PaymentStateMachine};
use blvm_protocol::bip119::bare_ctv_script;
use blvm_protocol::payment::PaymentOutput;
use serde_json::json;
use std::sync::Arc;

mod support;
use support::stub_node_api::MockNodeAPI;

fn merchant_outputs() -> Vec<PaymentOutput> {
    vec![PaymentOutput {
        script: vec![0x51, 0x87],
        amount: Some(100_000),
    }]
}

fn machine() -> Arc<PaymentStateMachine> {
    let processor =
        Arc::new(PaymentProcessor::new(PaymentConfig::default()).expect("payment processor"));
    Arc::new(PaymentStateMachine::new(processor))
}

async fn issued() -> (Arc<PaymentStateMachine>, PaymentRpc, String) {
    let state_machine = machine();
    state_machine.set_node_api(Arc::new(MockNodeAPI::active()));
    let (payment_id, _) = state_machine
        .create_payment_request(merchant_outputs(), None, true)
        .await
        .expect("create payment with covenant");
    let rpc = PaymentRpc::with_state_machine(state_machine.clone());
    (state_machine, rpc, payment_id)
}

fn funding_coin(
    state_machine: &PaymentStateMachine,
    payment_id: &str,
    txid: [u8; 32],
) -> (OutPoint, UTXO) {
    let issuance = state_machine
        .covenant_issuance(payment_id)
        .expect("issuance");
    (
        OutPoint {
            hash: txid,
            index: 0,
        },
        UTXO {
            value: issuance.customer_amount as i64,
            script_pubkey: issuance.covenant_script.into(),
            height: 100,
            is_coinbase: false,
        },
    )
}

fn txid_hex(txid: &[u8; 32]) -> String {
    blvm_node::storage::hashing::hash_to_rpc_hex(txid)
}

#[tokio::test]
async fn verify_accepts_a_confirmed_bare_ctv_output() {
    let (state_machine, rpc, payment_id) = issued().await;
    let txid = [0x11u8; 32];
    let (outpoint, utxo) = funding_coin(&state_machine, &payment_id, txid);
    state_machine.set_node_api(Arc::new(MockNodeAPI::active().with_utxo(outpoint, utxo)));

    let result = rpc
        .verify_covenant_proof(&json!([payment_id.clone(), txid_hex(&txid), 0u32]))
        .await
        .expect("verify");
    assert_eq!(result["verified"], true);
    assert_eq!(result["reason"], serde_json::Value::Null);

    let state = rpc
        .get_payment_state(&json!([payment_id.clone()]))
        .await
        .expect("state");
    assert_eq!(state["state"], "covenant_funded");
    assert_eq!(state["funding_vout"], 0);

    let again = rpc
        .verify_covenant_proof(&json!([payment_id, txid_hex(&txid), 0u32]))
        .await
        .expect("reverify");
    assert_eq!(again["verified"], true);
}

#[tokio::test]
async fn verify_rejects_a_missing_local_request() {
    let (_state_machine, rpc, _payment_id) = issued().await;
    let result = rpc
        .verify_covenant_proof(&json!(["missing", txid_hex(&[0x11u8; 32]), 0u32]))
        .await
        .expect("verify");
    assert_eq!(result["verified"], false);
    assert_eq!(result["reason"], "missing local request");
}

#[tokio::test]
async fn verify_rejects_a_missing_table_coin() {
    let (_state_machine, rpc, payment_id) = issued().await;
    let result = rpc
        .verify_covenant_proof(&json!([payment_id, txid_hex(&[0x11u8; 32]), 0u32]))
        .await
        .expect("verify");
    assert_eq!(result["verified"], false);
    assert_eq!(result["reason"], "missing table coin");
}

#[tokio::test]
async fn verify_rejects_inactive_ctv() {
    let (state_machine, rpc, payment_id) = issued().await;
    let txid = [0x11u8; 32];
    let (outpoint, utxo) = funding_coin(&state_machine, &payment_id, txid);
    state_machine.set_node_api(Arc::new(MockNodeAPI::inactive().with_utxo(outpoint, utxo)));
    let result = rpc
        .verify_covenant_proof(&json!([payment_id, txid_hex(&txid), 0u32]))
        .await
        .expect("verify");
    assert_eq!(result["verified"], false);
    assert_eq!(result["reason"], "CTV inactive");
}

#[tokio::test]
async fn verify_rejects_a_wrong_script() {
    let (state_machine, rpc, payment_id) = issued().await;
    let txid = [0x11u8; 32];
    let issuance = state_machine.covenant_issuance(&payment_id).unwrap();
    let outpoint = OutPoint {
        hash: txid,
        index: 0,
    };
    let utxo = UTXO {
        value: issuance.customer_amount as i64,
        script_pubkey: vec![0x51].into(),
        height: 100,
        is_coinbase: false,
    };
    state_machine.set_node_api(Arc::new(MockNodeAPI::active().with_utxo(outpoint, utxo)));
    let result = rpc
        .verify_covenant_proof(&json!([payment_id, txid_hex(&txid), 0u32]))
        .await
        .expect("verify");
    assert_eq!(result["verified"], false);
    assert_eq!(result["reason"], "wrong script");
}

#[tokio::test]
async fn verify_rejects_a_wrong_hash() {
    let (state_machine, rpc, payment_id) = issued().await;
    let txid = [0x11u8; 32];
    let issuance = state_machine.covenant_issuance(&payment_id).unwrap();
    let outpoint = OutPoint {
        hash: txid,
        index: 0,
    };
    let utxo = UTXO {
        value: issuance.customer_amount as i64,
        script_pubkey: bare_ctv_script(&[0x22u8; 32]).into(),
        height: 100,
        is_coinbase: false,
    };
    state_machine.set_node_api(Arc::new(MockNodeAPI::active().with_utxo(outpoint, utxo)));
    let result = rpc
        .verify_covenant_proof(&json!([payment_id, txid_hex(&txid), 0u32]))
        .await
        .expect("verify");
    assert_eq!(result["verified"], false);
    assert_eq!(result["reason"], "wrong hash");
}

#[tokio::test]
async fn verify_rejects_short_value() {
    let (state_machine, rpc, payment_id) = issued().await;
    let txid = [0x11u8; 32];
    let (outpoint, mut utxo) = funding_coin(&state_machine, &payment_id, txid);
    utxo.value -= 1;
    state_machine.set_node_api(Arc::new(MockNodeAPI::active().with_utxo(outpoint, utxo)));
    let result = rpc
        .verify_covenant_proof(&json!([payment_id, txid_hex(&txid), 0u32]))
        .await
        .expect("verify");
    assert_eq!(result["verified"], false);
    assert_eq!(result["reason"], "short value");
}

#[tokio::test]
async fn verify_rejects_an_unconfirmed_coin() {
    let (state_machine, rpc, payment_id) = issued().await;
    let txid = [0x11u8; 32];
    let (outpoint, mut utxo) = funding_coin(&state_machine, &payment_id, txid);
    utxo.height = 101;
    state_machine.set_node_api(Arc::new(
        MockNodeAPI::active()
            .with_utxo(outpoint, utxo)
            .with_tip_height(100),
    ));
    let result = rpc
        .verify_covenant_proof(&json!([payment_id, txid_hex(&txid), 0u32]))
        .await
        .expect("verify");
    assert_eq!(result["verified"], false);
    assert_eq!(result["reason"], "fewer than one confirmation");
}

#[tokio::test]
async fn verify_rejects_immature_coinbase() {
    let (state_machine, rpc, payment_id) = issued().await;
    let txid = [0x11u8; 32];
    let (outpoint, mut utxo) = funding_coin(&state_machine, &payment_id, txid);
    utxo.is_coinbase = true;
    state_machine.set_node_api(Arc::new(MockNodeAPI::active().with_utxo(outpoint, utxo)));
    let result = rpc
        .verify_covenant_proof(&json!([payment_id, txid_hex(&txid), 0u32]))
        .await
        .expect("verify");
    assert_eq!(result["verified"], false);
    assert_eq!(result["reason"], "coinbase below maturity");
}

#[tokio::test]
async fn verify_rejects_a_replayed_outpoint() {
    let state_machine = machine();
    state_machine.set_node_api(Arc::new(MockNodeAPI::active()));
    let (first_id, _) = state_machine
        .create_payment_request(merchant_outputs(), None, true)
        .await
        .unwrap();
    let (second_id, _) = state_machine
        .create_payment_request(
            vec![PaymentOutput {
                script: vec![0x51, 0x87],
                amount: Some(100_001),
            }],
            None,
            true,
        )
        .await
        .unwrap();
    assert_ne!(first_id, second_id);
    let txid = [0x11u8; 32];
    let (outpoint, utxo) = funding_coin(&state_machine, &first_id, txid);
    state_machine.set_node_api(Arc::new(MockNodeAPI::active().with_utxo(outpoint, utxo)));
    let rpc = PaymentRpc::with_state_machine(state_machine.clone());

    let first = rpc
        .verify_covenant_proof(&json!([first_id, txid_hex(&txid), 0u32]))
        .await
        .unwrap();
    assert_eq!(first["verified"], true);

    let second = rpc
        .verify_covenant_proof(&json!([second_id.clone(), txid_hex(&txid), 0u32]))
        .await
        .unwrap();
    assert_eq!(second["verified"], false);
    assert_eq!(second["reason"], "funding outpoint already accepted");
    assert!(matches!(
        state_machine.get_payment_state(&second_id).await.unwrap(),
        PaymentState::ProofCreated { .. }
    ));
}

#[tokio::test]
async fn module_api_verifycovenantproof_matches_rpc() {
    let (state_machine, rpc, payment_id) = issued().await;
    let txid = [0x11u8; 32];
    let (outpoint, utxo) = funding_coin(&state_machine, &payment_id, txid);
    state_machine.set_node_api(Arc::new(MockNodeAPI::active().with_utxo(outpoint, utxo)));
    let params = json!([payment_id, txid_hex(&txid), 0u32]);
    let rpc_result = rpc.verify_covenant_proof(&params).await.unwrap();

    let api = blvm_payment::api::PaymentModuleApi::new(rpc);
    let bytes = blvm_node::module::inter_module::api::ModuleAPI::handle_request(
        &api,
        "verifycovenantproof",
        &serde_json::to_vec(&params).unwrap(),
        "mesh",
    )
    .await
    .unwrap();
    let api_result: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(api_result, rpc_result);
    assert_eq!(api_result["verified"], true);
}
