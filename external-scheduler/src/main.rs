use {
    agave_external_scheduler::{
        loader_bootstrap::load_from_config, meta::StrategyMeta, runner::Runner,
    },
    agave_scheduling_utils::handshake::{ClientLogon, client},
    clap::{App, Arg},
    log::{error, info},
    std::{path::PathBuf, process::ExitCode, time::Duration},
};

fn main() -> ExitCode {
    env_logger::init();

    let matches = App::new("agave-external-scheduler")
        .version("0.1.0")
        .about("External scheduler-bindings runner hosting pluggable pack strategies")
        .arg(
            Arg::with_name("config")
                .long("config")
                .value_name("PATH")
                .takes_value(true)
                .required(true)
                .help("Path to the JSON5 plugin config"),
        )
        .get_matches();

    let config_path = PathBuf::from(matches.value_of("config").unwrap());

    let bootstrap = match load_from_config(&config_path) {
        Ok(b) => b,
        Err(err) => {
            error!("failed to load config {}: {err}", config_path.display());
            return ExitCode::from(1);
        }
    };

    let logon = ClientLogon {
        worker_count: bootstrap.config.worker_count,
        allocator_size: bootstrap.config.allocator_size_bytes,
        allocator_handles: bootstrap.config.allocator_handles,
        tpu_to_pack_capacity: bootstrap.config.tpu_to_pack_capacity,
        progress_tracker_capacity: bootstrap.config.progress_tracker_capacity,
        pack_to_worker_capacity: bootstrap.config.pack_to_worker_capacity,
        worker_to_pack_capacity: bootstrap.config.worker_to_pack_capacity,
        flags: 0,
    };

    let session = match client::connect(&bootstrap.config.socket_path, logon, Duration::from_secs(5))
    {
        Ok(s) => s,
        Err(err) => {
            error!(
                "handshake failed against {}: {err}",
                bootstrap.config.socket_path.display()
            );
            return ExitCode::from(2);
        }
    };

    let bridge = agave_scheduling_utils::bridge::SchedulerBindingsBridge::<StrategyMeta>::new(session);
    let mut runner = Runner::new(bridge, bootstrap.strategy, bootstrap.config.max_retention_slots);

    info!(
        "runner started: workers={} max_retention_slots={}",
        runner.worker_count(),
        bootstrap.config.max_retention_slots
    );

    loop {
        let _ingressed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| runner.tick()))
            .unwrap_or_else(|_| {
                error!("strategy panicked — exiting");
                std::process::exit(3);
            });
        // Brief yield; a real production setting might spin or use adaptive backoff.
        std::thread::sleep(Duration::from_micros(100));
    }
}
