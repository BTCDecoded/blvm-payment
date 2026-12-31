//! BIP70 Payment Protocol P2P Message Handlers
//!
//! Handles incoming BIP70 messages from the P2P network.
//! Uses unified PaymentProcessor for transport-agnostic payment processing.

#[cfg(feature = "ctv")]
use crate::engine::covenant::FundedCovenantProof;
use crate::engine::processor::PaymentProcessor;
#[cfg(feature = "ctv")]
use crate::engine::rpc::PaymentRpc;
use anyhow::Result;
#[cfg(feature = "ctv")]
use blvm_node::network::protocol::PaymentProofMessage;
use blvm_node::network::protocol::{
    GetPaymentRequestMessage, PaymentACKMessage, PaymentMessage, PaymentRequestMessage,
};
use blvm_protocol::payment::Bip70Error;
use hex;
#[cfg(feature = "ctv")]
use serde_json::json;
use std::sync::Arc;

/// Handle GetPaymentRequest message
///
/// Merchant node responds with PaymentRequest signed with their Bitcoin key.
/// Uses unified PaymentProcessor for transport-agnostic processing.
pub async fn handle_get_payment_request(
    request: &GetPaymentRequestMessage,
    processor: Option<Arc<PaymentProcessor>>,
) -> Result<PaymentRequestMessage> {
    let processor = processor.ok_or_else(|| anyhow::anyhow!("Payment processor not available"))?;

    // Convert payment_id from bytes to string
    let payment_id = hex::encode(&request.payment_id);

    // Get payment request using unified processor
    let payment_request = processor
        .get_payment_request(&payment_id)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to get payment request: {e}"))?;

    // Extract signature from embedded PaymentRequest signature field.
    // The PaymentRequest is already signed when created via PaymentProcessor.
    // If unsigned (None), reject rather than forwarding an unsigned payload over P2P.
    let merchant_signature = match payment_request.signature.clone() {
        Some(sig) if !sig.is_empty() => sig,
        _ => {
            return Err(anyhow::anyhow!(
                "PaymentRequest for {payment_id} is unsigned; refusing to forward unsigned BIP70 payload over P2P"
            ));
        }
    };

    // Extract merchant pubkey from PaymentRequest if available, otherwise use from request
    let merchant_pubkey = payment_request
        .merchant_pubkey
        .clone()
        .unwrap_or_else(|| request.merchant_pubkey.clone());

    // Convert to P2P message format
    Ok(PaymentRequestMessage {
        payment_request,
        payment_id: request.payment_id.clone(),
        merchant_pubkey,
        merchant_signature,
        #[cfg(feature = "ctv")]
        covenant_proof: None, // Can be set if CTV proof is created
    })
}

/// Handle Payment message
///
/// Merchant node processes payment and responds with PaymentACK.
/// Uses unified PaymentProcessor for transport-agnostic processing.
pub async fn handle_payment(
    payment_msg: &PaymentMessage,
    processor: Option<Arc<PaymentProcessor>>,
    merchant_private_key: Option<&[u8; 32]>,
) -> Result<PaymentACKMessage> {
    let processor = processor.ok_or_else(|| anyhow::anyhow!("Payment processor not available"))?;

    // Convert payment_id from bytes to string
    let payment_id = hex::encode(&payment_msg.payment_id);

    // Process payment using unified processor
    // PaymentProtocolServer::process_payment() signs the PaymentACK if merchant_key is provided
    let payment_ack = processor
        .process_payment(
            payment_msg.payment.clone(),
            payment_id,
            merchant_private_key,
        )
        .await
        .map_err(|e| anyhow::anyhow!("Payment processing failed: {e}"))?;

    // Extract signature from embedded PaymentACK signature field.
    // The PaymentACK is signed by PaymentProtocolServer::process_payment() when a merchant key is
    // provided. Reject unsigned ACKs to prevent forwarding unsigned P2P payloads.
    let merchant_signature = match payment_ack.signature.clone() {
        Some(sig) if !sig.is_empty() => sig,
        _ => {
            return Err(anyhow::anyhow!(
                "PaymentACK is unsigned (no merchant_key provided?); refusing to forward unsigned BIP70 payload over P2P"
            ));
        }
    };

    // Convert to P2P message format
    Ok(PaymentACKMessage {
        payment_ack,
        payment_id: payment_msg.payment_id.clone(),
        merchant_signature,
    })
}

/// Validate PaymentRequest message from P2P network
pub fn validate_payment_request_message(msg: &PaymentRequestMessage) -> Result<(), Bip70Error> {
    use blvm_protocol::payment::PaymentProtocolClient;
    PaymentProtocolClient::validate_payment_request(
        &msg.payment_request,
        Some(&msg.merchant_pubkey),
    )
}

/// Parse a received payment proof and run the funded-output verifier.
#[cfg(feature = "ctv")]
pub async fn handle_payment_proof(payload: &[u8], rpc: &PaymentRpc) -> Result<serde_json::Value> {
    let message = parse_payment_proof_message(payload)?;
    let funded: FundedCovenantProof =
        bincode::deserialize(&message.covenant_proof).map_err(|error| {
            anyhow::anyhow!("payment proof is not a funded covenant proof: {error}")
        })?;
    if funded.proof.payment_request_id != message.payment_request_id {
        return Err(anyhow::anyhow!(
            "payment proof request id does not match the message"
        ));
    }
    let txid_hex = blvm_node::storage::hashing::hash_to_rpc_hex(&funded.funding_txid);
    rpc.verify_covenant_proof(&json!([
        message.payment_request_id,
        txid_hex,
        funded.funding_vout
    ]))
    .await
    .map_err(|error| anyhow::anyhow!("{error}"))
}

#[cfg(feature = "ctv")]
fn parse_payment_proof_message(payload: &[u8]) -> Result<PaymentProofMessage> {
    if let Ok(blvm_node::network::protocol::ProtocolMessage::PaymentProof(message)) =
        blvm_node::network::protocol::ProtocolParser::parse_message(payload)
    {
        return Ok(message);
    }
    let body = if payload.len() >= 24 {
        let payload_len =
            u32::from_le_bytes([payload[16], payload[17], payload[18], payload[19]]) as usize;
        if payload.len() >= 24 + payload_len {
            &payload[24..24 + payload_len]
        } else {
            payload
        }
    } else {
        payload
    };
    bincode::deserialize(body)
        .map_err(|error| anyhow::anyhow!("paymentproof decode failed: {error}"))
}

/// Validate PaymentACK message from merchant
pub fn validate_payment_ack_message(
    ack: &PaymentACKMessage,
    merchant_pubkey: &[u8],
) -> Result<(), Bip70Error> {
    use blvm_protocol::payment::PaymentProtocolClient;
    PaymentProtocolClient::validate_payment_ack(
        &ack.payment_ack,
        &ack.merchant_signature,
        merchant_pubkey,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn get_payment_request_requires_processor() {
        let request = GetPaymentRequestMessage {
            merchant_pubkey: vec![0x02; 33],
            payment_id: vec![0xab; 32],
            network: "regtest".into(),
        };
        assert!(handle_get_payment_request(&request, None).await.is_err());
    }

    #[tokio::test]
    async fn handle_payment_requires_processor() {
        let payment = PaymentMessage {
            payment_id: vec![0xcd; 32],
            payment: blvm_protocol::payment::Payment {
                merchant_data: None,
                transactions: vec![],
                refund_to: None,
                memo: None,
            },
            customer_signature: None,
        };
        assert!(handle_payment(&payment, None, None).await.is_err());
    }
}
