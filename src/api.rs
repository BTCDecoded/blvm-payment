//! ModuleAPI for other modules. Paid GetModule and mesh call `getpaymentstate`.

use crate::engine::rpc::PaymentRpc;
use blvm_node::module::inter_module::api::ModuleAPI;
use blvm_node::module::traits::ModuleError;

/// Payment module API for other modules.
pub struct PaymentModuleApi {
    rpc: PaymentRpc,
}

impl PaymentModuleApi {
    pub fn new(rpc: PaymentRpc) -> Self {
        Self { rpc }
    }
}

#[async_trait::async_trait]
impl ModuleAPI for PaymentModuleApi {
    async fn handle_request(
        &self,
        method: &str,
        params: &[u8],
        _caller_module_id: &str,
    ) -> Result<Vec<u8>, ModuleError> {
        match method {
            "getpaymentstate" => {
                let params_json: serde_json::Value =
                    serde_json::from_slice(params).map_err(|e| {
                        ModuleError::OperationError(format!("getpaymentstate params: {e}"))
                    })?;
                let value = self
                    .rpc
                    .get_payment_state(&params_json)
                    .await
                    .map_err(|e| ModuleError::OperationError(e.to_string()))?;
                serde_json::to_vec(&value).map_err(|e| {
                    ModuleError::OperationError(format!("getpaymentstate serialize: {e}"))
                })
            }
            "verifycovenantproof" => {
                let params_json: serde_json::Value =
                    serde_json::from_slice(params).map_err(|e| {
                        ModuleError::OperationError(format!("verifycovenantproof params: {e}"))
                    })?;
                let value = self
                    .rpc
                    .verify_covenant_proof(&params_json)
                    .await
                    .map_err(|e| ModuleError::OperationError(e.to_string()))?;
                serde_json::to_vec(&value).map_err(|e| {
                    ModuleError::OperationError(format!("verifycovenantproof serialize: {e}"))
                })
            }
            _ => Err(ModuleError::OperationError(format!(
                "Unknown method: {method}"
            ))),
        }
    }

    fn list_methods(&self) -> Vec<String> {
        vec![
            "getpaymentstate".to_string(),
            "verifycovenantproof".to_string(),
        ]
    }

    fn api_version(&self) -> u32 {
        1
    }
}
