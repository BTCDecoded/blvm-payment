//! blvm-payment — payment request module.
//!
//! The default node does not serve these methods. Load this process when a client needs them.

use anyhow::Result;
use blvm_node::config::PaymentConfig;
use blvm_node::module::ipc::protocol::{
    InvocationMessage, InvocationResultMessage, InvocationResultPayload, InvocationType,
};
use blvm_payment::PaymentModule;
use blvm_payment::api::PaymentModuleApi;
use blvm_sdk::module::{
    InvocationContext, ModuleBootstrap, ModuleDb, run_module_with_setup_and_api,
};
use std::sync::Arc;
use tracing::warn;

const MODULE_NAME: &str = "blvm-payment";

#[tokio::main]
async fn main() -> Result<()> {
    let bootstrap = ModuleBootstrap::init_module(MODULE_NAME);
    let db = ModuleDb::open_or_temp(&bootstrap.data_dir, MODULE_NAME)?;

    let setup = move |node_api: Arc<dyn blvm_node::module::traits::NodeAPI>,
                      db: Arc<dyn blvm_node::storage::database::Database>,
                      data_dir: &std::path::Path| {
        let config_path = data_dir.join("config.toml");
        async move {
            let config = std::fs::read_to_string(&config_path)
                .ok()
                .and_then(|text| toml::from_str::<PaymentConfig>(&text).ok())
                .unwrap_or_default();
            let module = PaymentModule::open_configured(db, config)
                .map_err(blvm_node::module::traits::ModuleError::Other)?
                .with_node(node_api);
            let api = Arc::new(PaymentModuleApi::new(module.rpc()))
                as Arc<dyn blvm_node::module::inter_module::api::ModuleAPI>;
            Ok((module.clone(), module, api))
        }
    };

    let dispatch = |invocation: InvocationMessage,
                    ctx: InvocationContext,
                    module: &PaymentModule,
                    cli: &PaymentModule| {
        let (success, payload, error) = match &invocation.invocation_type {
            InvocationType::Cli { subcommand, args } => {
                let args: Vec<String> = args.clone();
                match cli.dispatch_cli(&ctx, subcommand, &args) {
                    Ok(stdout) => (
                        true,
                        Some(InvocationResultPayload::Cli {
                            stdout,
                            stderr: String::new(),
                            exit_code: 0,
                        }),
                        None,
                    ),
                    Err(e) => (false, None, Some(e.to_string())),
                }
            }
            InvocationType::Rpc { method, params } => {
                let db_ref = ctx.db();
                match module.dispatch_rpc(method, params, db_ref) {
                    Ok(v) => (true, Some(InvocationResultPayload::Rpc(v)), None),
                    Err(e) => (false, None, Some(e.to_string())),
                }
            }
            InvocationType::ModuleApi { .. } => (
                false,
                None,
                Some("ModuleApi is handled by run_module_with_setup_and_api".to_string()),
            ),
            _ => (false, None, Some("unsupported invocation".to_string())),
        };
        InvocationResultMessage {
            correlation_id: invocation.correlation_id,
            success,
            payload,
            error,
        }
    };

    let rpc_names = PaymentModule::rpc_method_names();
    let cli_spec = PaymentModule::cli_spec();

    run_module_with_setup_and_api(
        bootstrap.socket_path.clone(),
        &bootstrap.module_id,
        MODULE_NAME,
        env!("CARGO_PKG_VERSION"),
        cli_spec,
        rpc_names.as_slice(),
        PaymentModule::event_types(),
        dispatch,
        |event, module: &PaymentModule, ctx| {
            let module = module.clone();
            let ctx = ctx.clone();
            async move { module.dispatch_event(event, &ctx).await }
        },
        setup,
        db.as_db(),
        bootstrap.data_dir.as_path(),
    )
    .await?;

    warn!("blvm-payment shutting down");
    Ok(())
}
