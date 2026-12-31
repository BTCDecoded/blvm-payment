//! Unified Payment State Machine
//!
//! Coordinates all payment interfaces (P2P, CTV, RPC, REST) through a unified state machine.
//! Manages payment lifecycle from request creation through settlement confirmation.

#[cfg(feature = "ctv")]
use crate::engine::covenant::{CovenantEngine, CovenantProof};
#[cfg(not(feature = "ctv"))]
type CovenantProof = (); // Stub type when CTV feature is disabled
use crate::engine::processor::{PaymentError, PaymentProcessor};
use blvm_node::Hash;
use blvm_protocol::payment::PaymentOutput;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
#[cfg(feature = "ctv")]
use tracing::debug;
use tracing::{info, warn};

/// Payment state in the state machine
#[derive(Debug, Clone, PartialEq)]
pub enum PaymentState {
    /// Payment request created, waiting for covenant proof
    RequestCreated { request_id: String },
    /// CTV covenant proof created, ready for broadcast
    ProofCreated {
        request_id: String,
        #[cfg(feature = "ctv")]
        covenant_proof: CovenantProof,
    },
    /// Payment proof broadcast via P2P
    ProofBroadcast {
        request_id: String,
        #[cfg(feature = "ctv")]
        covenant_proof: CovenantProof,
        broadcast_peers: Vec<SocketAddr>,
    },
    /// Confirmed bare CTV output matches the stored covenant.
    #[cfg(feature = "ctv")]
    CovenantFunded {
        request_id: String,
        covenant_proof: CovenantProof,
        funding_txid: Hash,
        funding_vout: u32,
    },
    /// Transaction in mempool (settlement pending)
    InMempool { request_id: String, tx_hash: Hash },
    /// Settlement confirmed on-chain
    Settled {
        request_id: String,
        tx_hash: Hash,
        block_hash: Hash,
        confirmation_count: u32,
        /// Stored for reorg restart (SettlementMonitor restart when downgraded to InMempool)
        expected_outputs: Option<Vec<PaymentOutput>>,
    },
    /// Block reorged out; re-verifying or waiting for re-broadcast
    ReorgPending {
        request_id: String,
        tx_hash: Hash,
        reason: String,
        /// Stored for restart when periodic recheck finds tx in mempool
        expected_outputs: Option<Vec<PaymentOutput>>,
    },
    /// Payment failed or rejected
    Failed { request_id: String, reason: String },
}

/// Unified payment state machine
pub struct PaymentStateMachine {
    /// Payment states (request_id -> PaymentState)
    states: Arc<Mutex<HashMap<String, PaymentState>>>,
    /// Covenant engine for CTV proof creation
    #[cfg(feature = "ctv")]
    covenant_engine: Arc<CovenantEngine>,
    /// Payment processor for core payment logic
    payment_processor: Arc<PaymentProcessor>,
    /// Vault engine for vault management
    #[cfg(feature = "ctv")]
    vault_engine: Option<Arc<crate::engine::vault::VaultEngine>>,
    /// Pool engine for payment pools
    #[cfg(feature = "ctv")]
    pool_engine: Option<Arc<crate::engine::pool::PoolEngine>>,
    /// Congestion manager for transaction batching
    #[cfg(feature = "ctv")]
    congestion_manager:
        Option<Arc<tokio::sync::Mutex<crate::engine::congestion::CongestionManager>>>,
    /// Node API used to send payment-proof bytes to a peer.
    #[cfg(feature = "ctv")]
    network_sender: Arc<std::sync::Mutex<Option<Arc<dyn blvm_node::module::traits::NodeAPI>>>>,
    /// Merchant outputs kept after the stored request is rewritten to the CTV funding output.
    #[cfg(feature = "ctv")]
    merchant_outputs: Arc<Mutex<HashMap<String, Vec<PaymentOutput>>>>,
    /// Issuance facts for a covenant payment: script, fee, and customer-facing amount.
    #[cfg(feature = "ctv")]
    covenant_issuance: Arc<Mutex<HashMap<String, CovenantIssuance>>>,
    /// Funding outpoints already accepted for a payment.
    #[cfg(feature = "ctv")]
    accepted_outpoints: Arc<Mutex<HashMap<(Hash, u32), String>>>,
}

/// Facts returned when a CTV payment request is issued.
#[cfg(feature = "ctv")]
#[derive(Debug, Clone)]
pub struct CovenantIssuance {
    pub merchant_outputs: Vec<PaymentOutput>,
    pub covenant_script: Vec<u8>,
    pub template_hash: blvm_node::Hash,
    pub spend_fee: u64,
    pub customer_amount: u64,
}

impl PaymentStateMachine {
    /// Create a new payment state machine
    pub fn new(payment_processor: Arc<PaymentProcessor>) -> Self {
        #[cfg(feature = "ctv")]
        let covenant_engine = Arc::new(CovenantEngine::new());

        Self {
            states: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(feature = "ctv")]
            covenant_engine: covenant_engine.clone(),
            payment_processor,
            #[cfg(feature = "ctv")]
            vault_engine: Some(Arc::new(crate::engine::vault::VaultEngine::new(
                covenant_engine.clone(),
            ))),
            #[cfg(feature = "ctv")]
            pool_engine: Some(Arc::new(crate::engine::pool::PoolEngine::new(
                covenant_engine.clone(),
            ))),
            #[cfg(feature = "ctv")]
            congestion_manager: None, // Will be initialized with mempool/storage if needed
            #[cfg(feature = "ctv")]
            network_sender: Arc::new(std::sync::Mutex::new(None)), // Set by NetworkManager
            #[cfg(feature = "ctv")]
            merchant_outputs: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(feature = "ctv")]
            covenant_issuance: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(feature = "ctv")]
            accepted_outpoints: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Install the node API used to send payment-proof bytes.
    #[cfg(feature = "ctv")]
    pub fn set_node_api(&self, api: Arc<dyn blvm_node::module::traits::NodeAPI>) {
        *self
            .network_sender
            .lock()
            .expect("payment state machine network_sender mutex poisoned") = Some(api);
    }

    /// CTV issuance and vault/pool/batch refuse unless this node reports CTV active.
    #[cfg(feature = "ctv")]
    pub async fn require_ctv_active(
        &self,
    ) -> Result<blvm_node::module::traits::CtvPaymentContext, PaymentError> {
        let api = self
            .network_sender
            .lock()
            .expect("payment state machine network_sender mutex poisoned")
            .clone()
            .ok_or_else(|| {
                PaymentError::ProcessingError("CTV payment context unavailable".to_string())
            })?;
        let context = api.get_ctv_payment_context().await.map_err(|err| {
            PaymentError::ProcessingError(format!("CTV payment context unavailable: {err}"))
        })?;
        if !context.ctv_active {
            return Err(PaymentError::ProcessingError(
                "CTV is not active on this node".to_string(),
            ));
        }
        Ok(context)
    }

    /// Issuance facts for a covenant payment, if that request was issued.
    #[cfg(feature = "ctv")]
    pub fn covenant_issuance(&self, payment_id: &str) -> Option<CovenantIssuance> {
        self.covenant_issuance
            .lock()
            .unwrap()
            .get(payment_id)
            .cloned()
    }

    /// Node API installed for chain reads. `None` when the module has no node.
    #[cfg(feature = "ctv")]
    pub fn node_api(&self) -> Option<Arc<dyn blvm_node::module::traits::NodeAPI>> {
        self.network_sender
            .lock()
            .expect("payment state machine network_sender mutex poisoned")
            .clone()
    }

    /// Stored covenant for a payment, if issuance already ran.
    #[cfg(feature = "ctv")]
    pub fn stored_covenant(&self, payment_id: &str) -> Option<CovenantProof> {
        match self.states.lock().unwrap().get(payment_id) {
            Some(PaymentState::ProofCreated { covenant_proof, .. })
            | Some(PaymentState::ProofBroadcast { covenant_proof, .. })
            | Some(PaymentState::CovenantFunded { covenant_proof, .. }) => {
                Some(covenant_proof.clone())
            }
            _ => None,
        }
    }

    /// Record a verified funding outpoint. The same outpoint cannot fund two payments.
    #[cfg(feature = "ctv")]
    pub fn record_covenant_funded(
        &self,
        payment_id: &str,
        covenant_proof: CovenantProof,
        funding_txid: Hash,
        funding_vout: u32,
    ) -> Result<(), PaymentError> {
        let mut accepted = self.accepted_outpoints.lock().unwrap();
        if let Some(existing) = accepted.get(&(funding_txid, funding_vout))
            && existing != payment_id
        {
            return Err(PaymentError::ProcessingError(
                "funding outpoint already accepted".to_string(),
            ));
        }
        accepted.insert((funding_txid, funding_vout), payment_id.to_string());
        self.states.lock().unwrap().insert(
            payment_id.to_string(),
            PaymentState::CovenantFunded {
                request_id: payment_id.to_string(),
                covenant_proof,
                funding_txid,
                funding_vout,
            },
        );
        Ok(())
    }

    /// True when this outpoint was already accepted for any payment.
    #[cfg(feature = "ctv")]
    pub fn outpoint_accepted(&self, funding_txid: &Hash, funding_vout: u32) -> bool {
        self.accepted_outpoints
            .lock()
            .unwrap()
            .contains_key(&(*funding_txid, funding_vout))
    }

    /// Funding coin left the UTXO table. Return to `proof_created` and drop the outpoint.
    #[cfg(feature = "ctv")]
    pub fn clear_covenant_funded(&self, payment_id: &str) -> Result<(), PaymentError> {
        let mut states = self.states.lock().unwrap();
        let Some(PaymentState::CovenantFunded {
            covenant_proof,
            funding_txid,
            funding_vout,
            ..
        }) = states.get(payment_id).cloned()
        else {
            return Ok(());
        };
        self.accepted_outpoints
            .lock()
            .unwrap()
            .remove(&(funding_txid, funding_vout));
        states.insert(
            payment_id.to_string(),
            PaymentState::ProofCreated {
                request_id: payment_id.to_string(),
                covenant_proof,
            },
        );
        Ok(())
    }

    /// Create payment state machine with storage
    #[cfg(feature = "ctv")]
    pub fn with_storage(
        payment_processor: Arc<PaymentProcessor>,
        storage: Option<Arc<dyn blvm_node::storage::database::Database>>,
    ) -> Self {
        let covenant_engine = Arc::new(CovenantEngine::new());

        let vault_engine = if let Some(ref storage) = storage {
            Some(Arc::new(crate::engine::vault::VaultEngine::with_storage(
                covenant_engine.clone(),
                Arc::clone(storage),
            )))
        } else {
            Some(Arc::new(crate::engine::vault::VaultEngine::new(
                covenant_engine.clone(),
            )))
        };

        let pool_engine = if let Some(ref storage) = storage {
            Some(Arc::new(crate::engine::pool::PoolEngine::with_storage(
                covenant_engine.clone(),
                Arc::clone(storage),
            )))
        } else {
            Some(Arc::new(crate::engine::pool::PoolEngine::new(
                covenant_engine.clone(),
            )))
        };

        Self {
            states: Arc::new(Mutex::new(HashMap::new())),
            covenant_engine: covenant_engine.clone(),
            payment_processor,
            vault_engine,
            pool_engine,
            congestion_manager: None, // Will be initialized with mempool/storage if needed
            network_sender: Arc::new(std::sync::Mutex::new(None)), // Set by NetworkManager
            merchant_outputs: Arc::new(Mutex::new(HashMap::new())),
            covenant_issuance: Arc::new(Mutex::new(HashMap::new())),
            accepted_outpoints: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    /// Create with congestion manager
    #[cfg(feature = "ctv")]
    pub fn with_congestion_manager(
        mut self,
        storage: Option<Arc<dyn blvm_node::storage::database::Database>>,
        config: crate::engine::congestion::BatchConfig,
    ) -> Self {
        use crate::engine::congestion::CongestionManager;
        self.congestion_manager = Some(Arc::new(tokio::sync::Mutex::new(CongestionManager::new(
            self.covenant_engine.clone(),
            storage,
            config,
        ))));
        self
    }

    /// Get vault engine
    #[cfg(feature = "ctv")]
    pub fn vault_engine(&self) -> Option<Arc<crate::engine::vault::VaultEngine>> {
        self.vault_engine.as_ref().map(Arc::clone)
    }

    /// Get pool engine
    #[cfg(feature = "ctv")]
    pub fn pool_engine(&self) -> Option<Arc<crate::engine::pool::PoolEngine>> {
        self.pool_engine.as_ref().map(Arc::clone)
    }

    /// Get congestion manager
    #[cfg(feature = "ctv")]
    pub fn congestion_manager(
        &self,
    ) -> Option<Arc<tokio::sync::Mutex<crate::engine::congestion::CongestionManager>>> {
        self.congestion_manager.as_ref().map(Arc::clone)
    }

    /// Process payment request (from P2P, RPC, or REST)
    ///
    /// Creates a payment request and optionally creates a CTV covenant proof
    /// for instant payment proof.
    ///
    /// # Arguments
    ///
    /// * `outputs` - Payment outputs
    /// * `merchant_data` - Optional merchant data
    /// * `create_covenant` - Whether to create CTV proof immediately
    ///
    /// # Returns
    ///
    /// Payment request ID and optional covenant proof
    pub async fn create_payment_request(
        &self,
        outputs: Vec<blvm_protocol::payment::PaymentOutput>,
        merchant_data: Option<Vec<u8>>,
        create_covenant: bool,
    ) -> Result<(String, Option<CovenantProof>), PaymentError> {
        #[cfg(feature = "ctv")]
        if create_covenant {
            self.require_ctv_active().await?;
            crate::engine::covenant::CovenantEngine::require_merchant_outputs(&outputs)?;
        }

        // Create payment request using payment processor
        let payment_request = self
            .payment_processor
            .create_payment_request(outputs.clone(), merchant_data, None)
            .await?;

        // Generate payment ID (same method used internally by PaymentProcessor)
        use sha2::{Digest, Sha256};
        let serialized = bincode::serialize(&payment_request).unwrap_or_default();
        let hash = Sha256::digest(&serialized);
        let payment_id = hex::encode(&hash[..16]); // Use first 16 bytes for ID

        // Store payment request
        {
            let mut states = self.states.lock().unwrap();
            states.insert(
                payment_id.clone(),
                PaymentState::RequestCreated {
                    request_id: payment_id.clone(),
                },
            );
        }

        info!("Payment request created: {}", payment_id);

        // Create CTV covenant proof if requested. A failed covenant fails the call.
        let covenant_proof = if create_covenant {
            #[cfg(feature = "ctv")]
            {
                Some(self.create_covenant_proof(&payment_id).await?)
            }
            #[cfg(not(feature = "ctv"))]
            {
                return Err(PaymentError::FeatureNotEnabled(
                    "CTV covenant requires --features ctv".to_string(),
                ));
            }
        } else {
            None
        };

        Ok((payment_id, covenant_proof))
    }

    /// Create CTV covenant proof for existing payment request
    ///
    /// # Arguments
    ///
    /// * `payment_request_id` - ID of the payment request
    ///
    /// # Returns
    ///
    /// CTV covenant proof
    pub async fn create_covenant_proof(
        &self,
        payment_request_id: &str,
    ) -> Result<CovenantProof, PaymentError> {
        #[cfg(not(feature = "ctv"))]
        {
            let _ = payment_request_id;
            Err(PaymentError::FeatureNotEnabled(
                "CTV covenant requires --features ctv".to_string(),
            ))
        }

        #[cfg(feature = "ctv")]
        {
            let context = self.require_ctv_active().await?;

            // Get payment request
            let payment_request = self
                .payment_processor
                .get_payment_request(payment_request_id)
                .await?;

            let merchant_outputs = self
                .merchant_outputs
                .lock()
                .unwrap()
                .get(payment_request_id)
                .cloned()
                .unwrap_or_else(|| payment_request.payment_details.outputs.clone());
            let merchant_sum = crate::engine::covenant::CovenantEngine::require_merchant_outputs(
                &merchant_outputs,
            )?;

            // Create covenant proof from merchant outputs. Dummy prevouts are not stored.
            let covenant_proof = self.covenant_engine.create_payment_covenant(
                payment_request_id,
                &merchant_outputs,
                None,
            )?;
            let covenant_script = crate::engine::covenant::CovenantEngine::covenant_script(
                &covenant_proof.template_hash,
            );
            let spend_fee = crate::engine::covenant::CovenantEngine::spend_fee(
                &merchant_outputs,
                context.min_relay_fee_sat_per_kvb,
            );
            let customer_amount = merchant_sum.checked_add(spend_fee).ok_or_else(|| {
                PaymentError::ProcessingError("customer-facing amount overflow".to_string())
            })?;

            self.payment_processor.replace_payment_outputs(
                payment_request_id,
                vec![PaymentOutput {
                    script: covenant_script.clone(),
                    amount: Some(customer_amount),
                }],
            )?;
            self.merchant_outputs
                .lock()
                .unwrap()
                .insert(payment_request_id.to_string(), merchant_outputs.clone());
            self.covenant_issuance.lock().unwrap().insert(
                payment_request_id.to_string(),
                CovenantIssuance {
                    merchant_outputs,
                    covenant_script,
                    template_hash: covenant_proof.template_hash,
                    spend_fee,
                    customer_amount,
                },
            );

            // Update state to ProofCreated
            {
                let mut states = self.states.lock().unwrap();
                states.insert(
                    payment_request_id.to_string(),
                    PaymentState::ProofCreated {
                        request_id: payment_request_id.to_string(),
                        covenant_proof: covenant_proof.clone(),
                    },
                );
            }

            info!("Covenant proof created for payment: {}", payment_request_id);

            Ok(covenant_proof)
        }
    }

    /// Broadcast payment proof via P2P
    ///
    /// # Arguments
    ///
    /// * `payment_request_id` - ID of the payment request
    /// * `peers` - List of peers to broadcast to
    ///
    /// # Returns
    ///
    /// Number of peers the proof was broadcast to
    pub async fn broadcast_proof(
        &self,
        payment_request_id: &str,
        peers: Vec<SocketAddr>,
    ) -> Result<usize, PaymentError> {
        #[cfg(not(feature = "ctv"))]
        {
            let _ = (payment_request_id, peers);
            Err(PaymentError::FeatureNotEnabled(
                "CTV covenant requires --features ctv".to_string(),
            ))
        }

        #[cfg(feature = "ctv")]
        {
            // Get current state
            let state = self.get_payment_state(payment_request_id).await?;

            // Get covenant proof from state
            let covenant_proof = match &state {
                PaymentState::ProofCreated { covenant_proof, .. } => covenant_proof.clone(),
                PaymentState::ProofBroadcast {
                    broadcast_peers, ..
                } => {
                    // Already broadcast, return current peer count
                    return Ok(broadcast_peers.len());
                }
                _ => {
                    return Err(PaymentError::ProcessingError(format!(
                        "Cannot broadcast proof from state: {state:?}"
                    )));
                }
            };

            // Update state to ProofBroadcast only after wire send is queued.
            let mut broadcast_peers = Vec::new();

            // Broadcast via NetworkManager when sender is available.
            let api = self
                .network_sender
                .lock()
                .expect("payment state machine network_sender mutex poisoned")
                .clone();
            if let Some(api) = api {
                use blvm_node::network::protocol::{ProtocolMessage, ProtocolParser};

                let (funding_txid, funding_vout) = match &state {
                    PaymentState::CovenantFunded {
                        funding_txid,
                        funding_vout,
                        ..
                    } => (*funding_txid, *funding_vout),
                    _ => ([0u8; 32], 0),
                };
                let proof_bytes =
                    bincode::serialize(&crate::engine::covenant::FundedCovenantProof {
                        funding_txid,
                        funding_vout,
                        proof: covenant_proof.clone(),
                    })
                    .unwrap_or_default();
                let payment_proof_msg = blvm_node::network::protocol::PaymentProofMessage {
                    request_id: 0,
                    payment_request_id: payment_request_id.to_string(),
                    covenant_proof: proof_bytes,
                    transaction_template: None,
                };

                let protocol_msg = ProtocolMessage::PaymentProof(payment_proof_msg);

                match ProtocolParser::serialize_message(&protocol_msg) {
                    Ok(serialized) => {
                        for peer_addr in &peers {
                            match api
                                .send_peer_transport_payload(
                                    peer_addr.to_string(),
                                    serialized.clone(),
                                )
                                .await
                            {
                                Ok(()) => {
                                    debug!(
                                        "Queued payment proof for {} (payment_id: {}, {} bytes)",
                                        peer_addr,
                                        payment_request_id,
                                        serialized.len()
                                    );
                                    broadcast_peers.push(*peer_addr);
                                }
                                Err(e) => {
                                    warn!(
                                        "Failed to queue payment proof for {} (payment_id: {}): {}",
                                        peer_addr, payment_request_id, e
                                    );
                                }
                            }
                        }

                        if !broadcast_peers.is_empty() {
                            info!(
                                "Payment proof queued for {} of {} peers (payment_id: {})",
                                broadcast_peers.len(),
                                peers.len(),
                                payment_request_id
                            );
                        }
                    }
                    Err(e) => {
                        warn!(
                            "Failed to serialize payment proof message: {} (payment_id: {})",
                            e, payment_request_id
                        );
                    }
                }
            } else {
                debug!(
                    "Network sender not available, payment proof not broadcast (payment_id: {})",
                    payment_request_id
                );
            }

            if !broadcast_peers.is_empty() {
                let mut states = self.states.lock().unwrap();
                states.insert(
                    payment_request_id.to_string(),
                    PaymentState::ProofBroadcast {
                        request_id: payment_request_id.to_string(),
                        covenant_proof,
                        broadcast_peers: broadcast_peers.clone(),
                    },
                );
            }

            Ok(broadcast_peers.len())
        }
    }

    /// Update payment state to InMempool
    ///
    /// Called when payment transaction is detected in mempool.
    pub async fn mark_in_mempool(
        &self,
        payment_request_id: &str,
        tx_hash: Hash,
    ) -> Result<(), PaymentError> {
        let mut states = self.states.lock().unwrap();
        states.insert(
            payment_request_id.to_string(),
            PaymentState::InMempool {
                request_id: payment_request_id.to_string(),
                tx_hash,
            },
        );

        info!(
            "Payment transaction in mempool: {} (tx: {})",
            payment_request_id,
            hex::encode(tx_hash)
        );

        Ok(())
    }

    /// Update payment state to Settled
    ///
    /// Called when payment transaction is confirmed on-chain.
    /// `expected_outputs` are stored for reorg restart (SettlementMonitor can be restarted when downgraded to InMempool).
    pub async fn mark_settled(
        &self,
        payment_request_id: &str,
        tx_hash: Hash,
        block_hash: Hash,
        confirmation_count: u32,
        expected_outputs: Option<Vec<PaymentOutput>>,
    ) -> Result<(), PaymentError> {
        let mut states = self.states.lock().unwrap();
        states.insert(
            payment_request_id.to_string(),
            PaymentState::Settled {
                request_id: payment_request_id.to_string(),
                tx_hash,
                block_hash,
                confirmation_count,
                expected_outputs,
            },
        );

        info!(
            "Payment settled: {} (tx: {}, block: {}, confirmations: {})",
            payment_request_id,
            hex::encode(tx_hash),
            hex::encode(block_hash),
            confirmation_count
        );

        // Trigger decryption if this is a module payment
        // Note: Decryption will be handled by the caller or a background task
        // that checks payment state and decrypts modules

        Ok(())
    }

    /// Mark payment as failed
    pub async fn mark_failed(
        &self,
        payment_request_id: &str,
        reason: String,
    ) -> Result<(), PaymentError> {
        let mut states = self.states.lock().unwrap();
        states.insert(
            payment_request_id.to_string(),
            PaymentState::Failed {
                request_id: payment_request_id.to_string(),
                reason: reason.clone(),
            },
        );

        warn!("Payment failed: {} - {}", payment_request_id, reason);

        Ok(())
    }

    /// Mark payment as reorg-pending (block disconnected, tx not in mempool)
    pub async fn mark_reorg_pending(
        &self,
        payment_request_id: &str,
        tx_hash: Hash,
        reason: String,
        expected_outputs: Option<Vec<PaymentOutput>>,
    ) -> Result<(), PaymentError> {
        let mut states = self.states.lock().unwrap();
        states.insert(
            payment_request_id.to_string(),
            PaymentState::ReorgPending {
                request_id: payment_request_id.to_string(),
                tx_hash,
                reason: reason.clone(),
                expected_outputs,
            },
        );

        warn!(
            "Payment reorg-pending: {} (tx: {}) - {}",
            payment_request_id,
            hex::encode(tx_hash),
            reason
        );

        Ok(())
    }

    /// Module binding stored on a module payment request, if this id is one.
    ///
    /// Paid GetModule matches `module_name`, `module_hash`, and `amount_sats`
    /// from `getpaymentstate`. A request without merchant module metadata
    /// returns `None`.
    pub async fn payment_request_binding(
        &self,
        payment_request_id: &str,
    ) -> Result<Option<(String, String, u64)>, PaymentError> {
        let request = self
            .payment_processor
            .get_payment_request(payment_request_id)
            .await?;
        let Some(merchant_data) = request.payment_details.merchant_data.as_ref() else {
            return Ok(None);
        };
        let Ok(metadata) = serde_json::from_slice::<serde_json::Value>(merchant_data) else {
            return Ok(None);
        };
        if metadata
            .get("payment_type")
            .and_then(|value| value.as_str())
            != Some("module_payment")
        {
            return Ok(None);
        }
        let Some(module_name) = metadata
            .get("module_name")
            .and_then(|value| value.as_str())
            .map(str::to_string)
        else {
            return Ok(None);
        };
        let Some(module_hash) = metadata
            .get("module_hash")
            .and_then(|value| value.as_str())
            .map(str::to_string)
        else {
            return Ok(None);
        };
        let amount_sats = metadata
            .get("price_sats")
            .and_then(|value| value.as_u64())
            .unwrap_or_else(|| {
                request
                    .payment_details
                    .outputs
                    .iter()
                    .filter_map(|output| output.amount)
                    .sum()
            });
        Ok(Some((module_name, module_hash, amount_sats)))
    }

    /// Total output amount (satoshis) for a stored payment request.
    pub async fn payment_request_amount_sats(
        &self,
        payment_request_id: &str,
    ) -> Result<u64, PaymentError> {
        let request = self
            .payment_processor
            .get_payment_request(payment_request_id)
            .await?;
        Ok(request
            .payment_details
            .outputs
            .iter()
            .filter_map(|o| o.amount)
            .sum())
    }

    /// BIP70 outputs for a stored payment request (None if not on this node).
    pub async fn payment_request_outputs(
        &self,
        payment_request_id: &str,
    ) -> Result<Vec<PaymentOutput>, PaymentError> {
        let request = self
            .payment_processor
            .get_payment_request(payment_request_id)
            .await?;
        Ok(request.payment_details.outputs)
    }

    /// Get current payment state
    pub async fn get_payment_state(
        &self,
        payment_request_id: &str,
    ) -> Result<PaymentState, PaymentError> {
        let states = self.states.lock().unwrap();
        states
            .get(payment_request_id)
            .cloned()
            .ok_or_else(|| PaymentError::RequestNotFound(payment_request_id.to_string()))
    }

    /// Get all payment states (for listing)
    pub fn list_payment_states(&self) -> HashMap<String, PaymentState> {
        let states = self.states.lock().unwrap();
        states.clone()
    }

    /// Create module payment request with CTV covenant support
    ///
    /// This integrates module payments with the unified payment state machine,
    /// enabling CTV covenant proofs for instant payment verification.
    ///
    /// # Arguments
    ///
    /// * `manifest` - Module manifest containing payment configuration
    /// * `node_script` - Node operator's payment script (10% of payment)
    /// * `merchant_key` - Optional merchant key for signing
    /// * `create_covenant` - Whether to create CTV proof immediately
    ///
    /// # Returns
    ///
    /// Payment request ID and optional covenant proof
    pub async fn create_module_payment_request(
        &self,
        manifest: &blvm_node::module::registry::manifest::ModuleManifest,
        module_hash: &[u8; 32], // Module hash for encryption key derivation
        node_script: Vec<u8>,   // Node operator's payment script (10% of payment)
        merchant_key: Option<&[u8; 32]>,
        create_covenant: bool,
    ) -> Result<(String, Option<CovenantProof>), PaymentError> {
        // Create module payment request using payment processor
        let payment_request = self
            .payment_processor
            .create_module_payment_request(manifest, module_hash, node_script, merchant_key)
            .await?;

        // Generate payment ID
        use sha2::{Digest, Sha256};
        let serialized = bincode::serialize(&payment_request).unwrap_or_default();
        let hash = Sha256::digest(&serialized);
        let payment_id = hex::encode(&hash[..16]);

        // Store payment request
        {
            let mut states = self.states.lock().unwrap();
            states.insert(
                payment_id.clone(),
                PaymentState::RequestCreated {
                    request_id: payment_id.clone(),
                },
            );
        }

        info!("Module payment request created: {}", payment_id);

        // Create CTV covenant proof if requested. A failed covenant fails the call.
        let covenant_proof = if create_covenant {
            #[cfg(feature = "ctv")]
            {
                Some(self.create_covenant_proof(&payment_id).await?)
            }
            #[cfg(not(feature = "ctv"))]
            {
                return Err(PaymentError::FeatureNotEnabled(
                    "CTV covenant requires --features ctv".to_string(),
                ));
            }
        } else {
            None
        };

        Ok((payment_id, covenant_proof))
    }
}
