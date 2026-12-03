pub mod constants {
    pub use util_layer::constants::*;
}

mod upload;
mod auto_tuning;
mod ui;
mod download;
mod command_center;
mod config_and_parameter_parsing;
mod error_print;
mod list;
mod remove;
mod filesystem_checker;
mod traits;
mod bucket;
mod upload_singlepart;
mod upload_multipart;
pub mod download_multipart;
pub mod download_singlepart;
mod bucket_and_path_parser;

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::config_and_parameter_parsing::read_and_validate_command_line_arguments;
use crate::error_print::{print_error, print_fatal_error};
use tokio;
use tracing_subscriber::{EnvFilter, fmt};
use util_layer::SnowConfig;
use util_layer::snowcopy_result::SnowcopyResult;

// Avoid musl's default allocator due to lackluster performance on systems with many cores
#[cfg(not(target_env = "msvc"))]
use jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

fn main() {
    init_logging();

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Failed to build tokio runtime");

    let result = runtime.block_on(run());

    // Stop all worker threads (incl. hyper connection tasks still streaming bodies). This can happen during cancellation.
    runtime.shutdown_timeout(Duration::from_secs(5));

    if let Some(error) = result.fatal_error {
        print_fatal_error(&error);
        std::process::exit(error.code().as_i32());
    } else if let Some(error) = result.error {
        print_error(&error);
        std::process::exit(error.code().as_i32());
    }
}

async fn run() -> SnowcopyResult {
    let start_time = Instant::now();

    let snow_config = read_and_validate_command_line_arguments().await;

    match snow_config {
        SnowConfig::Download(config) => {
            let config = Arc::new(config);
            let silent = config.quiet;
            let res = download::run_download(config).await;
            if !silent {
                println!("Program execution time: {:.2?}", start_time.elapsed());
            }
            res
        }
        SnowConfig::Upload(config) => {
            let config = Arc::new(config);
            let silent = config.quiet;
            let res = upload::run_upload(&config).await;
            if !silent {
                println!("Program execution time: {:.2?}", start_time.elapsed());
            }
            res
        }
        SnowConfig::List(config) => {
            list::list(config).await
        }

        SnowConfig::Remove(config) => {
            let silent = config.quiet;
            let res = remove::remove(config).await;
            if !silent {
                println!("Program execution time: {:.2?}", start_time.elapsed());
            }
            res
        }
        SnowConfig::Config(config) => {
            config::run_tui(config)
        }
    }
}

fn init_logging() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("info,hyper=info,hyper_util=info"));

    fmt()
        .with_env_filter(filter)
        .with_target(true)
        .init();
}