//! Payment RPC commands
//!
//! Provides JSON-RPC methods for payment operations including:
//! - Creating payment requests
//! - Creating CTV covenant proofs
//! - Querying payment state
//! - Settlement monitoring

use crate::engine::chain::ChainView;
#[cfg(feature = "ctv")]
use crate::engine::covenant::CovenantEngine;
use crate::engine::processor::PaymentError;
use crate::engine::state_machine::{PaymentState, PaymentStateMachine};
use blvm_node::rpc::params::{param_bool_default, param_str};
#[cfg(feature = "ctv")]
use blvm_node::utils::current_timestamp;
use blvm_node::{Hash, Transaction};
use blvm_protocol::payment::PaymentOutput;
use serde_json::{Value, json};
use std::sync::Arc;
use tracing::debug;

/// Default number of confirmations before considering a payment "safe for release" (RPC and REST).
pub const DEFAULT_SAFE_DEPTH: u32 = 6;

/// Payment RPC handler
#[derive(Clone)]
pub struct PaymentRpc {
    state_machine: Option<Arc<PaymentStateMachine>>,
    /// Chain read used when this process does not hold mempool or storage.
    lookup: Option<Arc<dyn PaymentTxLookup>>,
    chain: Option<Arc<dyn ChainView>>,
}

impl Default for PaymentRpc {
    fn default() -> Self {
        Self::new()
    }
}

impl PaymentRpc {
    /// Create a new payment RPC handler
    pub fn new() -> Self {
        Self {
            state_machine: None,
            lookup: None,
            chain: None,
        }
    }

    /// Create with payment state machine
    pub fn with_state_machine(state_machine: Arc<PaymentStateMachine>) -> Self {
        Self {
            state_machine: Some(state_machine),
            lookup: None,
            chain: None,
        }
    }

    /// Resolve `verifyonchainpaymentbytx` through this lookup instead of node storage.
    pub fn with_tx_lookup(mut self, lookup: Arc<dyn PaymentTxLookup>) -> Self {
        self.lookup = Some(lookup);
        self
    }

    pub fn with_chain(mut self, chain: Arc<dyn ChainView>) -> Self {
        self.chain = Some(chain);
        self
    }

    /// Memory read. Does not call the node.
    fn state_machine_memory(&self) -> Result<Arc<PaymentStateMachine>, PaymentError> {
        self.state_machine
            .as_ref()
            .ok_or_else(|| {
                PaymentError::ProcessingError("Payment state machine not available".to_string())
            })
            .map(Arc::clone)
    }

    /// Get payment state machine, refreshing tip and fee views first.
    async fn get_state_machine(&self) -> Result<Arc<PaymentStateMachine>, PaymentError> {
        self.refresh_views().await?;
        self.state_machine_memory()
    }

    async fn refresh_views(&self) -> Result<(), PaymentError> {
        let Some(chain) = &self.chain else {
            return Ok(());
        };
        let Some(state_machine) = &self.state_machine else {
            return Ok(());
        };
        #[cfg(feature = "ctv")]
        {
            if let Some(vault) = state_machine.vault_engine() {
                let tip = chain.tip_height().await.unwrap_or(0);
                vault.set_tip_height(tip);
            }
            if let Some(manager) = state_machine.congestion_manager() {
                if let Ok((size, avg, median)) = chain.fee_summary().await {
                    manager.lock().await.observe_fees(size, avg, median);
                }
                let outbound = manager.lock().await.take_outbound();
                for tx in outbound {
                    if let Err(error) = chain.submit(tx).await {
                        tracing::warn!("batch submit failed: {error}");
                    }
                }
            }
        }
        let _ = (chain, state_machine);
        Ok(())
    }

    /// Create a payment request
    ///
    /// Params: ["outputs", "merchant_data", "create_covenant"]
    /// - outputs: Array of payment outputs [{amount, script_pubkey}, ...]
    /// - merchant_data: Optional merchant data (hex string)
    /// - create_covenant: Whether to create CTV proof immediately (default: false)
    ///
    /// Returns: {payment_id, covenant_proof (optional)}
    pub async fn create_payment_request(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: createpaymentrequest");

        let state_machine = self.get_state_machine().await?;

        // Parse outputs
        let outputs_value = params.get(0).ok_or_else(|| {
            PaymentError::ProcessingError("Missing 'outputs' parameter".to_string())
        })?;

        let outputs: Vec<PaymentOutput> = serde_json::from_value(outputs_value.clone())
            .map_err(|e| PaymentError::ProcessingError(format!("Invalid outputs format: {e}")))?;

        // Parse merchant_data (optional)
        let merchant_data = params
            .get(1)
            .and_then(|v| v.as_str())
            .and_then(|s| hex::decode(s).ok());

        // Parse create_covenant (optional, default: false)
        let create_covenant = param_bool_default(params, 2, false);

        // Create payment request
        let (payment_id, covenant_proof) = state_machine
            .create_payment_request(outputs, merchant_data, create_covenant)
            .await?;
        #[cfg(not(feature = "ctv"))]
        let _ = covenant_proof;

        // Build response
        #[cfg(feature = "ctv")]
        let mut response = json!({
            "payment_id": payment_id,
        });
        #[cfg(not(feature = "ctv"))]
        let response = json!({
            "payment_id": payment_id,
        });

        #[cfg(feature = "ctv")]
        {
            if let Some(proof) = covenant_proof {
                response["covenant_proof"] = serde_json::to_value(&proof).map_err(|e| {
                    PaymentError::ProcessingError(format!(
                        "Failed to serialize covenant proof: {e}"
                    ))
                })?;
                if let Some(issuance) = state_machine.covenant_issuance(&payment_id) {
                    response["outputs"] = serde_json::to_value(&issuance.merchant_outputs)
                        .map_err(|e| {
                            PaymentError::ProcessingError(format!(
                                "Failed to serialize merchant outputs: {e}"
                            ))
                        })?;
                    response["covenant_script"] = json!(hex::encode(&issuance.covenant_script));
                    response["template_hash"] = json!(hex::encode(issuance.template_hash));
                    response["spend_fee"] = json!(issuance.spend_fee);
                    response["amount"] = json!(issuance.customer_amount);
                    response["version"] = json!(2);
                    response["locktime"] = json!(0);
                    response["input_count"] = json!(1);
                    response["sequence"] = json!(0xffffffffu32);
                    response["input_index"] = json!(0);
                }
            }
        }

        Ok(response)
    }

    /// Create CTV covenant proof for existing payment request
    ///
    /// Params: ["payment_request_id"]
    /// - payment_request_id: ID of the payment request
    ///
    /// Returns: {covenant_proof}
    #[cfg(feature = "ctv")]
    pub async fn create_covenant_proof(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: createcovenantproof");

        let state_machine = self.get_state_machine().await?;

        let payment_request_id = params.get(0).and_then(|v| v.as_str()).ok_or_else(|| {
            PaymentError::ProcessingError("Missing 'payment_request_id' parameter".to_string())
        })?;

        let covenant_proof = state_machine
            .create_covenant_proof(payment_request_id)
            .await?;

        serde_json::to_value(&covenant_proof).map_err(|e| {
            PaymentError::ProcessingError(format!("Failed to serialize covenant proof: {e}"))
        })
    }

    /// Get payment state
    ///
    /// Params: ["payment_request_id"]
    /// - payment_request_id: ID of the payment request
    ///
    /// Returns: {state, details}
    pub async fn get_payment_state(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: getpaymentstate");

        // Memory read. Does not refresh views or call the node.
        let state_machine = self.state_machine_memory()?;

        let payment_request_id = param_str(params, 0).map(String::from).ok_or_else(|| {
            PaymentError::ProcessingError("Missing 'payment_request_id' parameter".to_string())
        })?;

        let state = state_machine.get_payment_state(&payment_request_id).await?;

        // Convert state to JSON
        let state_json = match &state {
            PaymentState::RequestCreated { request_id } => {
                json!({
                    "state": "request_created",
                    "request_id": request_id,
                })
            }
            #[cfg(feature = "ctv")]
            PaymentState::ProofCreated {
                request_id,
                covenant_proof,
            } => {
                json!({
                    "state": "proof_created",
                    "request_id": request_id,
                    "covenant_proof": serde_json::to_value(covenant_proof)
                        .map_err(|e| PaymentError::ProcessingError(
                            format!("Failed to serialize covenant proof: {e}")
                        ))?,
                })
            }
            #[cfg(feature = "ctv")]
            PaymentState::ProofBroadcast {
                request_id,
                covenant_proof,
                broadcast_peers,
            } => {
                json!({
                    "state": "proof_broadcast",
                    "request_id": request_id,
                    "covenant_proof": serde_json::to_value(covenant_proof)
                        .map_err(|e| PaymentError::ProcessingError(
                            format!("Failed to serialize covenant proof: {e}")
                        ))?,
                    "broadcast_peers": broadcast_peers.len(),
                })
            }
            #[cfg(feature = "ctv")]
            PaymentState::CovenantFunded {
                request_id,
                covenant_proof,
                funding_txid,
                funding_vout,
            } => {
                json!({
                    "state": "covenant_funded",
                    "request_id": request_id,
                    "covenant_proof": serde_json::to_value(covenant_proof)
                        .map_err(|e| PaymentError::ProcessingError(
                            format!("Failed to serialize covenant proof: {e}")
                        ))?,
                    "funding_txid": blvm_node::storage::hashing::hash_to_rpc_hex(funding_txid),
                    "funding_vout": funding_vout,
                })
            }
            PaymentState::InMempool {
                request_id,
                tx_hash,
            } => {
                json!({
                    "state": "in_mempool",
                    "request_id": request_id,
                    "tx_hash": blvm_node::storage::hashing::hash_to_rpc_hex(tx_hash),
                })
            }
            PaymentState::Settled {
                request_id,
                tx_hash,
                block_hash,
                confirmation_count,
                ..
            } => {
                json!({
                    "state": "settled",
                    "request_id": request_id,
                    "tx_hash": blvm_node::storage::hashing::hash_to_rpc_hex(tx_hash),
                    "block_hash": blvm_node::storage::hashing::hash_to_rpc_hex(block_hash),
                    "confirmation_count": confirmation_count,
                    "safe_for_release": *confirmation_count >= DEFAULT_SAFE_DEPTH,
                })
            }
            PaymentState::ReorgPending {
                request_id,
                tx_hash,
                reason,
                ..
            } => {
                json!({
                    "state": "reorg_pending",
                    "request_id": request_id,
                    "tx_hash": blvm_node::storage::hashing::hash_to_rpc_hex(tx_hash),
                    "reason": reason,
                })
            }
            PaymentState::Failed { request_id, reason } => {
                json!({
                    "state": "failed",
                    "request_id": request_id,
                    "reason": reason,
                })
            }
            #[cfg(not(feature = "ctv"))]
            #[allow(unreachable_patterns)]
            PaymentState::ProofCreated { .. } | PaymentState::ProofBroadcast { .. } => {
                unreachable!("CTV variants should not exist when CTV feature is disabled")
            }
        };

        Ok(attach_payment_binding(&state_machine, &payment_request_id, state_json).await)
    }

    /// Verify an on-chain payment against node state (path 3 / mesh adapters).
    ///
    /// Params: [payment_request_id, tx_hash_hex]
    ///
    /// Returns:
    /// ```json
    /// {
    ///   "verified": bool,
    ///   "state": "in_mempool" | "settled" | "pending" | "failed" | "not_found",
    ///   "amount_sats": u64 | null,
    ///   "tx_hash": "hex" | null,
    ///   "reason": "string" | null
    /// }
    /// ```
    pub async fn verify_on_chain_payment(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: verifyonchainpayment");

        let state_machine = self.get_state_machine().await?;

        let payment_request_id = param_str(params, 0).map(String::from).ok_or_else(|| {
            PaymentError::ProcessingError("Missing 'payment_request_id' parameter".to_string())
        })?;
        let tx_hash_hex = param_str(params, 1).map(String::from).ok_or_else(|| {
            PaymentError::ProcessingError("Missing 'tx_hash' parameter".to_string())
        })?;

        let tx_hash = decode_tx_hash(&tx_hash_hex)?;

        let amount_sats = state_machine
            .payment_request_amount_sats(&payment_request_id)
            .await
            .ok();

        let state = match state_machine.get_payment_state(&payment_request_id).await {
            Ok(state) => state,
            Err(PaymentError::RequestNotFound(_)) => {
                return Ok(json!({
                    "verified": false,
                    "state": "not_found",
                    "amount_sats": amount_sats,
                    "tx_hash": null,
                    "reason": "payment request not found",
                }));
            }
            Err(e) => return Err(e),
        };

        let response = match state {
            PaymentState::InMempool {
                request_id: _,
                tx_hash: stored,
            } if stored == tx_hash => json!({
                "verified": true,
                "state": "in_mempool",
                "amount_sats": amount_sats,
                "tx_hash": tx_hash_hex,
                "reason": null,
            }),
            PaymentState::Settled {
                request_id: _,
                tx_hash: stored,
                ..
            } if stored == tx_hash => json!({
                "verified": true,
                "state": "settled",
                "amount_sats": amount_sats,
                "tx_hash": tx_hash_hex,
                "reason": null,
            }),
            PaymentState::InMempool {
                tx_hash: stored, ..
            }
            | PaymentState::Settled {
                tx_hash: stored, ..
            } => json!({
                "verified": false,
                "state": "tx_mismatch",
                "amount_sats": amount_sats,
                "tx_hash": blvm_node::storage::hashing::hash_to_rpc_hex(&stored),
                "reason": "transaction hash does not match payment state",
            }),
            PaymentState::Failed { reason, .. } => json!({
                "verified": false,
                "state": "failed",
                "amount_sats": amount_sats,
                "tx_hash": null,
                "reason": reason,
            }),
            PaymentState::ReorgPending {
                tx_hash: stored,
                reason,
                ..
            } => {
                if stored == tx_hash {
                    json!({
                        "verified": false,
                        "state": "reorg_pending",
                        "amount_sats": amount_sats,
                        "tx_hash": tx_hash_hex,
                        "reason": reason,
                    })
                } else {
                    json!({
                        "verified": false,
                        "state": "tx_mismatch",
                        "amount_sats": amount_sats,
                        "tx_hash": blvm_node::storage::hashing::hash_to_rpc_hex(&stored),
                        "reason": "transaction hash does not match payment state",
                    })
                }
            }
            _ => json!({
                "verified": false,
                "state": "pending",
                "amount_sats": amount_sats,
                "tx_hash": null,
                "reason": "payment not yet in mempool or settled",
            }),
        };

        Ok(response)
    }

    /// Chain-level path-3 verify when local payment-request state is absent (two-node topology).
    ///
    /// Params: `[payment_request_id, tx_hash_hex, min_amount_sats]`
    ///
    /// The stored BIP70 outputs are required. A transaction is verified only when
    /// those scripts and amounts are present. A missing request fails closed.
    pub async fn verify_on_chain_payment_by_tx(
        &self,
        params: &Value,
    ) -> Result<Value, PaymentError> {
        debug!("RPC: verifyonchainpaymentbytx");

        let state_machine = self.get_state_machine().await?;

        let payment_request_id = param_str(params, 0).map(String::from).ok_or_else(|| {
            PaymentError::ProcessingError("Missing 'payment_request_id' parameter".to_string())
        })?;
        let tx_hash_hex = param_str(params, 1).map(String::from).ok_or_else(|| {
            PaymentError::ProcessingError("Missing 'tx_hash' parameter".to_string())
        })?;
        let min_amount_sats = params.get(2).and_then(|v| v.as_u64()).ok_or_else(|| {
            PaymentError::ProcessingError("Missing 'min_amount_sats' parameter".to_string())
        })?;

        if min_amount_sats == 0 {
            return Ok(json!({
                "verified": false,
                "state": "failed",
                "amount_sats": null,
                "tx_hash": null,
                "reason": "min_amount_sats must be non-zero",
            }));
        }

        let tx_hash = decode_tx_hash(&tx_hash_hex)?;

        // Fast path: local state machine tracks mempool/settled for this PR.
        if let Ok(state) = state_machine.get_payment_state(&payment_request_id).await {
            let use_local_state = matches!(
                state,
                PaymentState::InMempool { .. }
                    | PaymentState::Settled { .. }
                    | PaymentState::ReorgPending { .. }
            );
            if use_local_state {
                return self
                    .verify_on_chain_payment(&json!([payment_request_id, tx_hash_hex]))
                    .await;
            }
        }

        let Ok(expected_outputs) = state_machine
            .payment_request_outputs(&payment_request_id)
            .await
        else {
            return Ok(json!({
                "verified": false,
                "state": "request_not_found",
                "amount_sats": null,
                "tx_hash": tx_hash_hex,
                "reason": "payment request outputs are not available on this node",
            }));
        };

        let Some((tx, chain_state)) = self.lookup_tx_chain_state(&tx_hash).await? else {
            return Ok(json!({
                "verified": false,
                "state": "not_found",
                "amount_sats": null,
                "tx_hash": null,
                "reason": "transaction not found in mempool or chain",
            }));
        };

        if !transaction_matches_outputs(&tx, &expected_outputs) {
            return Ok(json!({
                "verified": false,
                "state": "output_mismatch",
                "amount_sats": null,
                "tx_hash": tx_hash_hex,
                "reason": "transaction outputs do not match payment request",
            }));
        }
        let amount_sats: u64 = expected_outputs.iter().filter_map(|o| o.amount).sum();

        if amount_sats < min_amount_sats {
            return Ok(json!({
                "verified": false,
                "state": "underpaid",
                "amount_sats": amount_sats,
                "tx_hash": tx_hash_hex,
                "reason": format!(
                    "output amount {amount_sats} sats below min_amount_sats {min_amount_sats}"
                ),
            }));
        }

        let (state, confirmations) = match chain_state {
            TxChainState::InMempool => ("in_mempool", 0),
            TxChainState::Confirmed { confirmations } => ("confirmed", confirmations),
        };

        Ok(json!({
            "verified": true,
            "state": state,
            "confirmations": confirmations,
            "amount_sats": amount_sats,
            "tx_hash": tx_hash_hex,
            "reason": null,
        }))
    }

    async fn lookup_tx_chain_state(
        &self,
        tx_hash: &Hash,
    ) -> Result<Option<(Transaction, TxChainState)>, PaymentError> {
        let Some(lookup) = &self.lookup else {
            return Err(PaymentError::ProcessingError(
                "chain access not available (mempool/storage not configured)".to_string(),
            ));
        };
        match lookup.find_tx(tx_hash).await? {
            Some((tx, true)) => Ok(Some((tx, TxChainState::InMempool))),
            Some((tx, false)) => {
                let confirmations = lookup.confirmations(tx_hash).await?.unwrap_or(1);
                Ok(Some((tx, TxChainState::Confirmed { confirmations })))
            }
            None => Ok(None),
        }
    }

    /// Verify a funded bare CTV output for a stored payment request.
    ///
    /// Params: [payment_request_id, funding_txid, funding_vout]
    ///
    /// Returns: `{ "verified": bool, "reason": string | null }`
    pub async fn verify_covenant_proof(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: verifycovenantproof");

        let reject = |reason: &str| {
            Ok(json!({
                "verified": false,
                "reason": reason,
            }))
        };

        let Some(payment_request_id) = param_str(params, 0).map(String::from) else {
            return reject("missing local request");
        };
        let Some(txid_hex) = param_str(params, 1) else {
            return reject("missing funding outpoint");
        };
        let Some(funding_vout) = params.get(2).and_then(|v| v.as_u64()) else {
            return reject("missing funding outpoint");
        };
        if funding_vout > u32::MAX as u64 {
            return reject("missing funding outpoint");
        }
        let funding_vout = funding_vout as u32;
        let Ok(funding_txid) = blvm_node::storage::hashing::hash_from_rpc_hex(txid_hex.trim())
        else {
            return reject("missing funding outpoint");
        };

        #[cfg(not(feature = "ctv"))]
        {
            let _ = (payment_request_id, funding_txid, funding_vout);
            reject("CTV feature not enabled on node")
        }

        #[cfg(feature = "ctv")]
        {
            let state_machine = self.state_machine_memory()?;
            let Some(issuance) = state_machine.covenant_issuance(&payment_request_id) else {
                return reject("missing local request");
            };
            let Some(proof) = state_machine.stored_covenant(&payment_request_id) else {
                return reject("missing local request");
            };
            let Some(api) = state_machine.node_api() else {
                return reject("no chain");
            };
            let Ok(context) = api.get_ctv_payment_context().await else {
                return reject("CTV inactive");
            };
            if !context.ctv_active {
                return reject("CTV inactive");
            }
            if state_machine.outpoint_accepted(&funding_txid, funding_vout) {
                if let Ok(PaymentState::CovenantFunded {
                    request_id,
                    funding_txid: accepted_txid,
                    funding_vout: accepted_vout,
                    ..
                }) = state_machine.get_payment_state(&payment_request_id).await
                    && request_id == payment_request_id
                    && accepted_txid == funding_txid
                    && accepted_vout == funding_vout
                {
                    return Ok(json!({
                        "verified": true,
                        "reason": null,
                    }));
                }
                return reject("funding outpoint already accepted");
            }

            let outpoint = blvm_node::OutPoint {
                hash: funding_txid,
                index: funding_vout,
            };
            let Ok(Some(utxo)) = api.get_utxo(&outpoint).await else {
                return reject("missing table coin");
            };
            let Some(coin_hash) =
                blvm_protocol::bip119::parse_bare_ctv_script(utxo.script_pubkey.as_ref())
            else {
                return reject("wrong script");
            };
            if coin_hash != proof.template_hash || coin_hash != issuance.template_hash {
                return reject("wrong hash");
            }
            let merchant_outputs: Vec<PaymentOutput> = proof
                .transaction_template
                .outputs
                .iter()
                .map(|output| PaymentOutput {
                    amount: Some(output.value),
                    script: output.script_pubkey.clone(),
                })
                .collect();
            if merchant_outputs != issuance.merchant_outputs {
                return reject("output mismatch");
            }
            let engine = CovenantEngine::new();
            if !engine.verify_covenant_proof(&proof, &issuance.merchant_outputs)? {
                return reject("output mismatch");
            }
            let Ok(tip) = api.get_block_height().await else {
                return reject("no chain");
            };
            if tip < utxo.height {
                return reject("fewer than one confirmation");
            }
            let confirmations = tip - utxo.height + 1;
            if confirmations < 1 {
                return reject("fewer than one confirmation");
            }
            if utxo.is_coinbase && confirmations < blvm_protocol::constants::COINBASE_MATURITY {
                return reject("coinbase below maturity");
            }
            if utxo.value < 0 || (utxo.value as u64) < issuance.customer_amount {
                return reject("short value");
            }
            let merchant_sum = issuance
                .merchant_outputs
                .iter()
                .map(|output| output.amount.unwrap_or(0))
                .sum::<u64>();
            if (utxo.value as u64) < merchant_sum.saturating_add(issuance.spend_fee) {
                return reject("fee short");
            }

            if state_machine
                .record_covenant_funded(&payment_request_id, proof, funding_txid, funding_vout)
                .is_err()
            {
                return reject("funding outpoint already accepted");
            }
            Ok(json!({
                "verified": true,
                "reason": null,
            }))
        }
    }

    /// Build and broadcast the committed spend of a verified funding outpoint.
    ///
    /// Params: [payment_request_id]
    ///
    /// Returns: `{ payment_id, tx_hash, state }`
    #[cfg(feature = "ctv")]
    pub async fn broadcast_covenant_spend(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: broadcastcovenantspend");

        let payment_request_id = param_str(params, 0).map(String::from).ok_or_else(|| {
            PaymentError::ProcessingError("Missing 'payment_request_id' parameter".to_string())
        })?;
        let state_machine = self.state_machine_memory()?;
        let PaymentState::CovenantFunded {
            covenant_proof,
            funding_txid,
            funding_vout,
            ..
        } = state_machine.get_payment_state(&payment_request_id).await?
        else {
            return Err(PaymentError::ProcessingError(
                "covenant spend requires a verified funding outpoint".to_string(),
            ));
        };
        let Some(issuance) = state_machine.covenant_issuance(&payment_request_id) else {
            return Err(PaymentError::ProcessingError(
                "missing local request".to_string(),
            ));
        };
        let Some(api) = state_machine.node_api() else {
            return Err(PaymentError::ProcessingError("no chain".to_string()));
        };
        let context = api.get_ctv_payment_context().await.map_err(|err| {
            PaymentError::ProcessingError(format!("CTV payment context unavailable: {err}"))
        })?;
        if !context.ctv_active {
            return Err(PaymentError::ProcessingError(
                "CTV is not active on this node".to_string(),
            ));
        }
        let outpoint = blvm_node::OutPoint {
            hash: funding_txid,
            index: funding_vout,
        };
        let Some(utxo) = api.get_utxo(&outpoint).await.map_err(|err| {
            PaymentError::ProcessingError(format!("funding outpoint read failed: {err}"))
        })?
        else {
            return Err(PaymentError::ProcessingError(
                "missing table coin".to_string(),
            ));
        };
        let merchant_sum = CovenantEngine::require_merchant_outputs(&issuance.merchant_outputs)?;
        if utxo.value < 0 || (utxo.value as u64) < merchant_sum.saturating_add(issuance.spend_fee) {
            return Err(PaymentError::ProcessingError(
                "funding output does not cover merchant outputs and spend fee".to_string(),
            ));
        }
        let tx = CovenantEngine::build_committed_spend(
            funding_txid,
            funding_vout,
            &issuance.merchant_outputs,
        )?;
        let engine = CovenantEngine::new();
        if !engine.verify_transaction_matches_covenant(&tx, &covenant_proof, 0)? {
            return Err(PaymentError::ProcessingError(
                "committed spend does not match the stored covenant".to_string(),
            ));
        }
        api.submit_mempool_transaction(tx.clone(), None)
            .await
            .map_err(|err| {
                PaymentError::ProcessingError(format!("submit_mempool_transaction failed: {err}"))
            })?;
        let tx_hash = blvm_protocol::block::calculate_tx_id(&tx);
        state_machine
            .mark_in_mempool(&payment_request_id, tx_hash)
            .await?;
        Ok(json!({
            "payment_id": payment_request_id,
            "tx_hash": blvm_node::storage::hashing::hash_to_rpc_hex(&tx_hash),
            "state": "in_mempool",
        }))
    }

    /// List all payment states
    ///
    /// Params: [] (no parameters)
    ///
    /// Returns: {payments: [{payment_id, state, ...}, ...]}
    pub async fn list_payments(&self, _params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: listpayments");

        let state_machine = self.get_state_machine().await?;

        let states = state_machine.list_payment_states();

        let payments: Vec<Value> = states
            .iter()
            .map(|(payment_id, state)| {
                let state_str = match state {
                    PaymentState::RequestCreated { .. } => "request_created",
                    #[cfg(feature = "ctv")]
                    PaymentState::ProofCreated { .. } => "proof_created",
                    #[cfg(feature = "ctv")]
                    PaymentState::ProofBroadcast { .. } => "proof_broadcast",
                    #[cfg(feature = "ctv")]
                    PaymentState::CovenantFunded { .. } => "covenant_funded",
                    #[cfg(not(feature = "ctv"))]
                    PaymentState::ProofCreated { .. } | PaymentState::ProofBroadcast { .. } => {
                        unreachable!("CTV variants should not exist when CTV feature is disabled")
                    }
                    PaymentState::InMempool { .. } => "in_mempool",
                    PaymentState::Settled { .. } => "settled",
                    PaymentState::ReorgPending { .. } => "reorg_pending",
                    PaymentState::Failed { .. } => "failed",
                };

                json!({
                    "payment_id": payment_id,
                    "state": state_str,
                })
            })
            .collect();

        Ok(json!({
            "payments": payments,
            "count": payments.len(),
        }))
    }

    // ========== VAULT RPC METHODS ==========

    /// Create a vault
    ///
    /// Params: ["vault_id", "deposit_amount", "withdrawal_script", "config"]
    /// - vault_id: Unique identifier for the vault
    /// - deposit_amount: Amount to deposit (satoshis)
    /// - withdrawal_script: Script pubkey for withdrawal (hex)
    /// - config: Vault configuration (optional)
    ///
    /// Returns: {vault_id, vault_state}
    #[cfg(feature = "ctv")]
    pub async fn create_vault(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: createvault");

        if !params.is_object() {
            return Err(PaymentError::ProcessingError(
                "Params must be a JSON object".to_string(),
            ));
        }

        let state_machine = self.get_state_machine().await?;
        state_machine.require_ctv_active().await?;
        let vault_engine = state_machine.vault_engine().ok_or_else(|| {
            PaymentError::ProcessingError("Vault engine not available".to_string())
        })?;

        let vault_id = params["vault_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("vault_id required".to_string()))?
            .to_string();

        let deposit_amount = params["deposit_amount"]
            .as_u64()
            .ok_or_else(|| PaymentError::ProcessingError("deposit_amount required".to_string()))?;

        let withdrawal_script_hex = params["withdrawal_script"].as_str().ok_or_else(|| {
            PaymentError::ProcessingError("withdrawal_script required".to_string())
        })?;
        let withdrawal_script = hex::decode(withdrawal_script_hex).map_err(|e| {
            PaymentError::ProcessingError(format!("Invalid withdrawal_script: {e}"))
        })?;

        let config = if params.get("config").is_some() && !params["config"].is_null() {
            serde_json::from_value(params["config"].clone())
                .map_err(|e| PaymentError::ProcessingError(format!("invalid vault config: {e}")))?
        } else {
            crate::engine::vault::VaultConfig::default()
        };

        let vault_state =
            vault_engine.create_vault(&vault_id, deposit_amount, withdrawal_script, config)?;

        Ok(json!({
            "vault_id": vault_state.vault_id,
            "vault_state": serde_json::to_value(&vault_state)
                .map_err(|e| PaymentError::ProcessingError(format!("Serialization error: {e}")))?,
        }))
    }

    /// Unvault funds (first step of withdrawal)
    ///
    /// Params: ["vault_id", "unvault_script"]
    /// - vault_id: Vault identifier
    /// - unvault_script: Script pubkey for unvault output (hex)
    ///
    /// Returns: {vault_id, vault_state}
    #[cfg(feature = "ctv")]
    pub async fn unvault(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: unvault");

        if !params.is_object() {
            return Err(PaymentError::ProcessingError(
                "Params must be a JSON object".to_string(),
            ));
        }

        let state_machine = self.get_state_machine().await?;
        state_machine.require_ctv_active().await?;
        let vault_engine = state_machine.vault_engine().ok_or_else(|| {
            PaymentError::ProcessingError("Vault engine not available".to_string())
        })?;

        let vault_id = params["vault_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("vault_id required".to_string()))?
            .to_string();

        let unvault_script_hex = params["unvault_script"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("unvault_script required".to_string()))?;
        let unvault_script = hex::decode(unvault_script_hex)
            .map_err(|e| PaymentError::ProcessingError(format!("Invalid unvault_script: {e}")))?;

        let vault_state = vault_engine
            .get_vault(&vault_id)?
            .ok_or_else(|| PaymentError::ProcessingError("Vault not found".to_string()))?;

        let updated_vault_state = vault_engine.unvault(&vault_state, unvault_script)?;

        Ok(json!({
            "vault_id": updated_vault_state.vault_id,
            "vault_state": serde_json::to_value(&updated_vault_state)
                .map_err(|e| PaymentError::ProcessingError(format!("Serialization error: {e}")))?,
        }))
    }

    /// Withdraw from vault
    ///
    /// Params: ["vault_id", "withdrawal_script", "current_block_height"]
    /// - vault_id: Vault identifier
    /// - withdrawal_script: Final destination script (hex)
    /// - current_block_height: Current blockchain height
    ///
    /// Returns: {vault_id, vault_state}
    #[cfg(feature = "ctv")]
    pub async fn withdraw_from_vault(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: withdrawfromvault");

        if !params.is_object() {
            return Err(PaymentError::ProcessingError(
                "Params must be a JSON object".to_string(),
            ));
        }

        let state_machine = self.get_state_machine().await?;
        state_machine.require_ctv_active().await?;
        let vault_engine = state_machine.vault_engine().ok_or_else(|| {
            PaymentError::ProcessingError("Vault engine not available".to_string())
        })?;

        let vault_id = params["vault_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("vault_id required".to_string()))?
            .to_string();

        let vault_state = vault_engine
            .get_vault(&vault_id)?
            .ok_or_else(|| PaymentError::ProcessingError("Vault not found".to_string()))?;

        let withdrawal_script_hex = params["withdrawal_script"].as_str().ok_or_else(|| {
            PaymentError::ProcessingError("withdrawal_script required".to_string())
        })?;
        let withdrawal_script = hex::decode(withdrawal_script_hex).map_err(|e| {
            PaymentError::ProcessingError(format!("Invalid withdrawal_script: {e}"))
        })?;

        let current_block_height = if let Some(chain) = &self.chain {
            chain.tip_height().await?
        } else {
            params["current_block_height"].as_u64().ok_or_else(|| {
                PaymentError::ProcessingError("node tip is not available".to_string())
            })?
        };

        let updated_vault_state =
            vault_engine.withdraw(&vault_state, withdrawal_script, current_block_height, None)?;

        Ok(json!({
            "vault_id": updated_vault_state.vault_id,
            "vault_state": serde_json::to_value(&updated_vault_state)
                .map_err(|e| PaymentError::ProcessingError(format!("Serialization error: {e}")))?,
        }))
    }

    /// Get vault state
    ///
    /// Params: ["vault_id"]
    /// - vault_id: Vault identifier
    ///
    /// Returns: {vault_id, vault_state}
    #[cfg(feature = "ctv")]
    pub async fn get_vault_state(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: getvaultstate");

        if !params.is_object() {
            return Err(PaymentError::ProcessingError(
                "Params must be a JSON object".to_string(),
            ));
        }

        let state_machine = self.get_state_machine().await?;
        let vault_engine = state_machine.vault_engine().ok_or_else(|| {
            PaymentError::ProcessingError("Vault engine not available".to_string())
        })?;

        let vault_id = params["vault_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("vault_id required".to_string()))?
            .to_string();

        let vault_state = vault_engine
            .get_vault(&vault_id)?
            .ok_or_else(|| PaymentError::ProcessingError("Vault not found".to_string()))?;

        Ok(json!({
            "vault_id": vault_state.vault_id,
            "vault_state": serde_json::to_value(&vault_state)
                .map_err(|e| PaymentError::ProcessingError(format!("Serialization error: {e}")))?,
        }))
    }

    // ========== POOL RPC METHODS ==========

    /// Create a payment pool
    ///
    /// Params: ["pool_id", "initial_participants", "config"]
    /// - pool_id: Unique identifier for the pool
    /// - initial_participants: Array of [participant_id, contribution, script_pubkey_hex]
    /// - config: Pool configuration (optional)
    ///
    /// Returns: {pool_id, pool_state}
    #[cfg(feature = "ctv")]
    pub async fn create_pool(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: createpool");

        if !params.is_object() {
            return Err(PaymentError::ProcessingError(
                "Params must be a JSON object".to_string(),
            ));
        }

        let state_machine = self.get_state_machine().await?;
        state_machine.require_ctv_active().await?;
        let pool_engine = state_machine.pool_engine().ok_or_else(|| {
            PaymentError::ProcessingError("Pool engine not available".to_string())
        })?;

        let pool_id = params["pool_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("pool_id required".to_string()))?
            .to_string();

        let participants_array = params["initial_participants"].as_array().ok_or_else(|| {
            PaymentError::ProcessingError("initial_participants required".to_string())
        })?;

        let mut initial_participants = Vec::new();
        for p in participants_array {
            let p_arr = p.as_array().ok_or_else(|| {
                PaymentError::ProcessingError("Each participant must be an array".to_string())
            })?;
            if p_arr.len() < 3 {
                return Err(PaymentError::ProcessingError(
                    "Each participant must have [participant_id, contribution, script_pubkey]"
                        .to_string(),
                ));
            }
            let participant_id = p_arr[0]
                .as_str()
                .ok_or_else(|| {
                    PaymentError::ProcessingError("participant_id required".to_string())
                })?
                .to_string();
            let contribution = p_arr[1].as_u64().ok_or_else(|| {
                PaymentError::ProcessingError("contribution required".to_string())
            })?;
            let script_hex = p_arr[2].as_str().ok_or_else(|| {
                PaymentError::ProcessingError("script_pubkey required".to_string())
            })?;
            let script = hex::decode(script_hex).map_err(|e| {
                PaymentError::ProcessingError(format!("Invalid script_pubkey: {e}"))
            })?;

            initial_participants.push((participant_id, contribution, script));
        }

        let config = if params.get("config").is_some() && !params["config"].is_null() {
            serde_json::from_value(params["config"].clone())
                .map_err(|e| PaymentError::ProcessingError(format!("invalid pool config: {e}")))?
        } else {
            crate::engine::pool::PoolConfig::default()
        };

        let pool_state = pool_engine.create_pool(&pool_id, initial_participants, config)?;

        Ok(json!({
            "pool_id": pool_state.pool_id,
            "pool_state": serde_json::to_value(&pool_state)
                .map_err(|e| PaymentError::ProcessingError(format!("Serialization error: {e}")))?,
        }))
    }

    /// Join a payment pool
    ///
    /// Params: ["pool_id", "participant_id", "contribution", "script_pubkey"]
    /// - pool_id: Pool identifier
    /// - participant_id: ID of new participant
    /// - contribution: Contribution amount (satoshis)
    /// - script_pubkey: Participant's script pubkey (hex)
    ///
    /// Returns: {pool_id, pool_state}
    #[cfg(feature = "ctv")]
    pub async fn join_pool(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: joinpool");

        if !params.is_object() {
            return Err(PaymentError::ProcessingError(
                "Params must be a JSON object".to_string(),
            ));
        }

        let state_machine = self.get_state_machine().await?;
        state_machine.require_ctv_active().await?;
        let pool_engine = state_machine.pool_engine().ok_or_else(|| {
            PaymentError::ProcessingError("Pool engine not available".to_string())
        })?;

        let pool_id = params["pool_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("pool_id required".to_string()))?
            .to_string();

        let participant_id = params["participant_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("participant_id required".to_string()))?
            .to_string();

        let contribution = params["contribution"]
            .as_u64()
            .ok_or_else(|| PaymentError::ProcessingError("contribution required".to_string()))?;

        let script_hex = params["script_pubkey"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("script_pubkey required".to_string()))?;
        let script_pubkey = hex::decode(script_hex)
            .map_err(|e| PaymentError::ProcessingError(format!("Invalid script_pubkey: {e}")))?;

        let pool_state = pool_engine
            .get_pool(&pool_id)?
            .ok_or_else(|| PaymentError::ProcessingError("Pool not found".to_string()))?;

        let updated_pool_state =
            pool_engine.join_pool(&pool_state, &participant_id, contribution, script_pubkey)?;

        Ok(json!({
            "pool_id": updated_pool_state.pool_id,
            "pool_state": serde_json::to_value(&updated_pool_state)
                .map_err(|e| PaymentError::ProcessingError(format!("Serialization error: {e}")))?,
        }))
    }

    /// Distribute funds from pool
    ///
    /// Params: ["pool_id", "distribution"]
    /// - pool_id: Pool identifier
    /// - distribution: Array of [participant_id, amount]
    ///
    /// Returns: {pool_id, pool_state, covenant_proof}
    #[cfg(feature = "ctv")]
    pub async fn distribute_pool(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: distributepool");

        if !params.is_object() {
            return Err(PaymentError::ProcessingError(
                "Params must be a JSON object".to_string(),
            ));
        }

        let state_machine = self.get_state_machine().await?;
        state_machine.require_ctv_active().await?;
        let pool_engine = state_machine.pool_engine().ok_or_else(|| {
            PaymentError::ProcessingError("Pool engine not available".to_string())
        })?;

        let pool_id = params["pool_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("pool_id required".to_string()))?
            .to_string();

        let distribution_array = params["distribution"].as_array().ok_or_else(|| {
            PaymentError::ProcessingError("distribution array required".to_string())
        })?;

        let mut distribution = Vec::new();
        for d in distribution_array {
            let d_arr = d.as_array().ok_or_else(|| {
                PaymentError::ProcessingError(
                    "Each distribution entry must be an array".to_string(),
                )
            })?;
            if d_arr.len() < 2 {
                return Err(PaymentError::ProcessingError(
                    "Each distribution entry must have [participant_id, amount]".to_string(),
                ));
            }
            let participant_id = d_arr[0]
                .as_str()
                .ok_or_else(|| {
                    PaymentError::ProcessingError("participant_id required".to_string())
                })?
                .to_string();
            let amount = d_arr[1]
                .as_u64()
                .ok_or_else(|| PaymentError::ProcessingError("amount required".to_string()))?;
            distribution.push((participant_id, amount));
        }

        let pool_state = pool_engine
            .get_pool(&pool_id)?
            .ok_or_else(|| PaymentError::ProcessingError("Pool not found".to_string()))?;

        let (updated_pool_state, covenant_proof) =
            pool_engine.distribute(&pool_state, distribution)?;

        Ok(json!({
            "pool_id": updated_pool_state.pool_id,
            "pool_state": serde_json::to_value(&updated_pool_state)
                .map_err(|e| PaymentError::ProcessingError(format!("Serialization error: {e}")))?,
            "covenant_proof": serde_json::to_value(&covenant_proof)
                .map_err(|e| PaymentError::ProcessingError(format!("Serialization error: {e}")))?,
        }))
    }

    /// Get payment pool state
    ///
    /// Params: ["pool_id"]
    /// - pool_id: Pool identifier
    ///
    /// Returns: {pool_id, pool_state}
    #[cfg(feature = "ctv")]
    pub async fn get_pool_state(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: getpoolstate");

        if !params.is_object() {
            return Err(PaymentError::ProcessingError(
                "Params must be a JSON object".to_string(),
            ));
        }

        let state_machine = self.get_state_machine().await?;
        let pool_engine = state_machine.pool_engine().ok_or_else(|| {
            PaymentError::ProcessingError("Pool engine not available".to_string())
        })?;

        let pool_id = params["pool_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("pool_id required".to_string()))?
            .to_string();

        let pool_state = pool_engine
            .get_pool(&pool_id)?
            .ok_or_else(|| PaymentError::ProcessingError("Pool not found".to_string()))?;

        Ok(json!({
            "pool_id": pool_state.pool_id,
            "pool_state": serde_json::to_value(&pool_state)
                .map_err(|e| PaymentError::ProcessingError(format!("Serialization error: {e}")))?,
        }))
    }

    // ========== CONGESTION RPC METHODS ==========

    /// Create a transaction batch
    ///
    /// Params: ["batch_id", "target_fee_rate"]
    /// - batch_id: Unique identifier for the batch
    /// - target_fee_rate: Target fee rate (sat/vbyte, optional)
    ///
    /// Returns: {batch_id}
    #[cfg(feature = "ctv")]
    pub async fn create_batch(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: createbatch");

        if !params.is_object() {
            return Err(PaymentError::ProcessingError(
                "Params must be a JSON object".to_string(),
            ));
        }

        let state_machine = self.get_state_machine().await?;
        state_machine.require_ctv_active().await?;
        let congestion_manager = state_machine.congestion_manager().ok_or_else(|| {
            PaymentError::ProcessingError("Congestion manager not available".to_string())
        })?;

        let batch_id = params["batch_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("batch_id required".to_string()))?
            .to_string();

        let target_fee_rate = params["target_fee_rate"].as_u64();

        let mut manager = congestion_manager.lock().await;
        let created_id = manager.create_batch(&batch_id, target_fee_rate);

        Ok(json!({
            "batch_id": created_id,
        }))
    }

    /// Add transaction to batch
    ///
    /// Params: ["batch_id", "tx_id", "outputs", "priority", "deadline"]
    /// - batch_id: Batch identifier
    /// - tx_id: Transaction ID
    /// - outputs: Array of payment outputs
    /// - priority: Transaction priority (low, normal, high, urgent)
    /// - deadline: Optional deadline (Unix timestamp)
    ///
    /// Returns: {batch_id, batch_size}
    #[cfg(feature = "ctv")]
    pub async fn add_to_batch(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: addtobatch");

        if !params.is_object() {
            return Err(PaymentError::ProcessingError(
                "Params must be a JSON object".to_string(),
            ));
        }

        let state_machine = self.get_state_machine().await?;
        state_machine.require_ctv_active().await?;
        let congestion_manager = state_machine.congestion_manager().ok_or_else(|| {
            PaymentError::ProcessingError("Congestion manager not available".to_string())
        })?;

        let batch_id = params["batch_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("batch_id required".to_string()))?
            .to_string();

        let tx_id = params["tx_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("tx_id required".to_string()))?
            .to_string();

        // Parse outputs
        let outputs_array = params["outputs"]
            .as_array()
            .ok_or_else(|| PaymentError::ProcessingError("outputs required".to_string()))?;

        let mut outputs = Vec::new();
        for o in outputs_array {
            let amount = o["amount"].as_u64();
            let script_hex = o["script_pubkey"].as_str().ok_or_else(|| {
                PaymentError::ProcessingError("script_pubkey required".to_string())
            })?;
            let script = hex::decode(script_hex).map_err(|e| {
                PaymentError::ProcessingError(format!("Invalid script_pubkey: {e}"))
            })?;

            outputs.push(PaymentOutput { script, amount });
        }

        let priority = if let Some(priority_str) = params["priority"].as_str() {
            match priority_str.to_lowercase().as_str() {
                "low" => crate::engine::congestion::TransactionPriority::Low,
                "normal" => crate::engine::congestion::TransactionPriority::Normal,
                "high" => crate::engine::congestion::TransactionPriority::High,
                "urgent" => crate::engine::congestion::TransactionPriority::Urgent,
                other => {
                    return Err(PaymentError::ProcessingError(format!(
                        "unknown priority {other}"
                    )));
                }
            }
        } else {
            crate::engine::congestion::TransactionPriority::Normal
        };

        let deadline = params["deadline"].as_u64();

        let pending_tx = crate::engine::congestion::PendingTransaction {
            tx_id,
            outputs,
            priority,
            created_at: current_timestamp(),
            deadline,
        };

        let mut manager = congestion_manager.lock().await;
        manager.add_to_batch(&batch_id, pending_tx)?;

        let batch = manager
            .get_batch(&batch_id)
            .ok_or_else(|| PaymentError::ProcessingError("Batch not found".to_string()))?;

        Ok(json!({
            "batch_id": batch_id,
            "batch_size": batch.transactions.len(),
        }))
    }

    /// Get congestion metrics
    ///
    /// Params: []
    ///
    /// Returns: {mempool_size, avg_fee_rate, median_fee_rate, estimated_blocks}
    #[cfg(feature = "ctv")]
    pub async fn get_congestion(&self, _params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: getcongestion");

        let state_machine = self.get_state_machine().await?;
        let congestion_manager = state_machine.congestion_manager().ok_or_else(|| {
            PaymentError::ProcessingError("Congestion manager not available".to_string())
        })?;

        let manager = congestion_manager.lock().await;
        let metrics = manager.check_congestion()?;

        Ok(json!({
            "mempool_size": metrics.mempool_size,
            "avg_fee_rate": metrics.avg_fee_rate,
            "median_fee_rate": metrics.median_fee_rate,
            "estimated_blocks": metrics.estimated_blocks,
            "collected_at": metrics.collected_at,
        }))
    }

    /// Get congestion metrics (alias for get_congestion)
    #[cfg(feature = "ctv")]
    pub async fn get_congestion_metrics(&self, params: &Value) -> Result<Value, PaymentError> {
        self.get_congestion(params).await
    }

    /// Broadcast batch when conditions are optimal
    ///
    /// Params: ["batch_id"]
    /// - batch_id: Batch identifier
    ///
    /// Returns: {batch_id, covenant_proof, ready_to_broadcast}
    #[cfg(feature = "ctv")]
    pub async fn broadcast_batch(&self, params: &Value) -> Result<Value, PaymentError> {
        debug!("RPC: broadcastbatch");

        let state_machine = self.get_state_machine().await?;
        state_machine.require_ctv_active().await?;
        let congestion_manager = state_machine.congestion_manager().ok_or_else(|| {
            PaymentError::ProcessingError("Congestion manager not available".to_string())
        })?;

        let batch_id = params["batch_id"]
            .as_str()
            .ok_or_else(|| PaymentError::ProcessingError("batch_id required".to_string()))?
            .to_string();

        let mut manager = congestion_manager.lock().await;
        let covenant_proof = manager.broadcast_batch(&batch_id)?;

        Ok(json!({
            "batch_id": batch_id,
            "covenant_proof": serde_json::to_value(&covenant_proof)
                .map_err(|e| PaymentError::ProcessingError(format!("Serialization error: {e}")))?,
            "ready_to_broadcast": true,
        }))
    }

    #[cfg(not(feature = "ctv"))]
    fn ctv_required() -> PaymentError {
        PaymentError::FeatureNotEnabled("CTV covenant requires --features ctv".to_string())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn create_covenant_proof(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn broadcast_covenant_spend(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn create_vault(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn unvault(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn withdraw_from_vault(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn get_vault_state(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn create_pool(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn join_pool(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn distribute_pool(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn get_pool_state(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn create_batch(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn add_to_batch(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn get_congestion(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn get_congestion_metrics(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }

    #[cfg(not(feature = "ctv"))]
    pub async fn broadcast_batch(&self, _params: &Value) -> Result<Value, PaymentError> {
        Err(Self::ctv_required())
    }
}

/// Read one transaction for `verifyonchainpaymentbytx` without opening node storage.
/// `in_mempool` is true when the transaction is not in a block yet.
#[async_trait::async_trait]
pub trait PaymentTxLookup: Send + Sync {
    async fn find_tx(&self, hash: &Hash) -> Result<Option<(Transaction, bool)>, PaymentError>;

    /// Confirmation count for a confirmed txid. `None` when metadata is absent.
    async fn confirmations(&self, _hash: &Hash) -> Result<Option<u32>, PaymentError> {
        Ok(None)
    }
}

#[derive(Debug, Clone, Copy)]
enum TxChainState {
    InMempool,
    Confirmed { confirmations: u32 },
}

async fn attach_payment_binding(
    state_machine: &PaymentStateMachine,
    payment_request_id: &str,
    mut state_json: Value,
) -> Value {
    if let Ok(Some((module_name, module_hash, amount_sats))) = state_machine
        .payment_request_binding(payment_request_id)
        .await
        && let Some(object) = state_json.as_object_mut()
    {
        object.insert("module_name".into(), json!(module_name));
        object.insert("module_hash".into(), json!(module_hash));
        object.insert("amount_sats".into(), json!(amount_sats));
        object.insert("amount".into(), json!(amount_sats));
    }
    state_json
}

fn decode_tx_hash(hex_str: &str) -> Result<blvm_node::Hash, PaymentError> {
    blvm_node::storage::hashing::hash_from_rpc_hex(hex_str)
        .map_err(|e| PaymentError::ProcessingError(format!("Invalid tx_hash hex: {e}")))
}

fn transaction_matches_outputs(tx: &Transaction, expected_outputs: &[PaymentOutput]) -> bool {
    use blvm_protocol::types::{ByteString, Integer, TransactionOutput};

    let expected_tx_outputs: Vec<TransactionOutput> = expected_outputs
        .iter()
        .filter_map(|po| {
            let amount = po.amount?;
            Some(TransactionOutput {
                value: Integer::from(amount as i64),
                script_pubkey: ByteString::from(po.script.clone()),
            })
        })
        .collect();

    if expected_tx_outputs.is_empty() || tx.outputs.len() < expected_tx_outputs.len() {
        return false;
    }

    let mut used = vec![false; tx.outputs.len()];
    for expected_output in &expected_tx_outputs {
        let mut found = false;
        for (i, tx_output) in tx.outputs.iter().enumerate() {
            if used[i] {
                continue;
            }
            if tx_output.value == expected_output.value
                && tx_output.script_pubkey == expected_output.script_pubkey
            {
                used[i] = true;
                found = true;
                break;
            }
        }
        if !found {
            return false;
        }
    }

    true
}
