//! Committed spend, funding reorg, and P2P paymentproof receive.

#![cfg(all(feature = "bip70-http", feature = "ctv"))]

use blvm_node::config::PaymentConfig;
use blvm_node::network::protocol::{PaymentProofMessage, ProtocolMessage, ProtocolParser};
use blvm_node::{OutPoint, UTXO};
use blvm_payment::engine::covenant::FundedCovenantProof;
use blvm_payment::engine::p2p::handle_payment_proof;
use blvm_payment::engine::processor::PaymentProcessor;
use blvm_payment::engine::reorg_handler::PaymentReorgHandler;
use blvm_payment::engine::rpc::PaymentRpc;
use blvm_payment::engine::state_machine::{PaymentState, PaymentStateMachine};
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

async fn funded() -> (
    Arc<PaymentStateMachine>,
    PaymentRpc,
    Arc<MockNodeAPI>,
    String,
    [u8; 32],
) {
    let processor =
        Arc::new(PaymentProcessor::new(PaymentConfig::default()).expect("payment processor"));
    let state_machine = Arc::new(PaymentStateMachine::new(processor));
    state_machine.set_node_api(Arc::new(MockNodeAPI::active()));
    let (payment_id, _) = state_machine
        .create_payment_request(merchant_outputs(), None, true)
        .await
        .expect("issue");
    let issuance = state_machine.covenant_issuance(&payment_id).unwrap();
    let txid = [0x11u8; 32];
    let mock = Arc::new(MockNodeAPI::active().with_utxo(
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
    ));
    state_machine.set_node_api(mock.clone());
    let rpc = PaymentRpc::with_state_machine(state_machine.clone());
    let verified = rpc
        .verify_covenant_proof(&json!([
            payment_id.clone(),
            blvm_node::storage::hashing::hash_to_rpc_hex(&txid),
            0u32
        ]))
        .await
        .unwrap();
    assert_eq!(verified["verified"], true);
    (state_machine, rpc, mock, payment_id, txid)
}

#[tokio::test]
async fn spend_requires_a_verified_funding_outpoint() {
    let processor =
        Arc::new(PaymentProcessor::new(PaymentConfig::default()).expect("payment processor"));
    let state_machine = Arc::new(PaymentStateMachine::new(processor));
    state_machine.set_node_api(Arc::new(MockNodeAPI::active()));
    let (payment_id, _) = state_machine
        .create_payment_request(merchant_outputs(), None, true)
        .await
        .unwrap();
    let rpc = PaymentRpc::with_state_machine(state_machine);
    let err = rpc
        .broadcast_covenant_spend(&json!([payment_id]))
        .await
        .expect_err("unfunded spend");
    assert!(
        err.to_string()
            .contains("covenant spend requires a verified funding outpoint"),
        "{err}"
    );
}

#[tokio::test]
async fn committed_spend_pays_merchant_outputs_and_enters_mempool() {
    let (state_machine, rpc, mock, payment_id, txid) = funded().await;
    let issuance = state_machine.covenant_issuance(&payment_id).unwrap();
    let response = rpc
        .broadcast_covenant_spend(&json!([payment_id.clone()]))
        .await
        .expect("broadcast spend");
    assert_eq!(response["state"], "in_mempool");

    let submitted = mock.submitted_transactions();
    assert_eq!(submitted.len(), 1);
    let tx = &submitted[0];
    assert_eq!(tx.version, 2);
    assert_eq!(tx.lock_time, 0);
    assert_eq!(tx.inputs.len(), 1);
    assert_eq!(tx.inputs[0].prevout.hash, txid);
    assert_eq!(tx.inputs[0].prevout.index, 0);
    assert!(tx.inputs[0].script_sig.is_empty());
    assert_eq!(tx.inputs[0].sequence, 0xffff_ffff);
    assert_eq!(tx.outputs.len(), 1);
    assert_eq!(tx.outputs[0].value, 100_000);
    assert_eq!(tx.outputs[0].script_pubkey.as_slice(), &[0x51, 0x87]);
    let leftover = issuance.customer_amount - 100_000;
    assert_eq!(leftover, issuance.spend_fee);

    let state = rpc.get_payment_state(&json!([payment_id])).await.unwrap();
    assert_eq!(state["state"], "in_mempool");
    assert_eq!(state["tx_hash"], response["tx_hash"]);
}

#[tokio::test]
async fn funding_reorg_returns_covenant_funded_to_proof_created() {
    let (state_machine, rpc, mock, payment_id, txid) = funded().await;
    mock.clear_utxo();
    PaymentReorgHandler::on_block_disconnected(
        &state_machine,
        None,
        None,
        None,
        &[0x33u8; 32],
        100,
    )
    .await;
    assert!(matches!(
        state_machine.get_payment_state(&payment_id).await.unwrap(),
        PaymentState::ProofCreated { .. }
    ));
    let result = rpc
        .verify_covenant_proof(&json!([
            payment_id,
            blvm_node::storage::hashing::hash_to_rpc_hex(&txid),
            0u32
        ]))
        .await
        .unwrap();
    assert_eq!(result["verified"], false);
    assert_eq!(result["reason"], "missing table coin");
}

#[tokio::test]
async fn paymentproof_receive_runs_the_funded_output_verifier() {
    let processor =
        Arc::new(PaymentProcessor::new(PaymentConfig::default()).expect("payment processor"));
    let state_machine = Arc::new(PaymentStateMachine::new(processor));
    state_machine.set_node_api(Arc::new(MockNodeAPI::active()));
    let (payment_id, proof) = state_machine
        .create_payment_request(merchant_outputs(), None, true)
        .await
        .unwrap();
    let proof = proof.expect("proof");
    let issuance = state_machine.covenant_issuance(&payment_id).unwrap();
    let txid = [0x11u8; 32];
    let mock = Arc::new(MockNodeAPI::active().with_utxo(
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
    ));
    state_machine.set_node_api(mock);
    let rpc = PaymentRpc::with_state_machine(state_machine.clone());
    let message = ProtocolMessage::PaymentProof(PaymentProofMessage {
        request_id: 0,
        payment_request_id: payment_id.clone(),
        covenant_proof: bincode::serialize(&FundedCovenantProof {
            funding_txid: txid,
            funding_vout: 0,
            proof,
        })
        .unwrap(),
        transaction_template: None,
    });
    let wire = ProtocolParser::serialize_message(&message).unwrap();
    let result = handle_payment_proof(&wire, &rpc).await.unwrap();
    assert_eq!(result["verified"], true);
    assert!(matches!(
        state_machine.get_payment_state(&payment_id).await.unwrap(),
        PaymentState::CovenantFunded { .. }
    ));
}
