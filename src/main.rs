//! The `talorad` command.

use std::path::PathBuf;
use std::process::ExitCode;

use kinetio::signal::{self, Signal, Signals};
use talorad::config::{Config, new_key};
use talorad::server::Server;
use talorad::{Error, Result};

const USAGE: &str = "usage:
  talorad serve --config FILE    run the server
  talorad check --config FILE    check a configuration file
  talorad key                    make a new API key and its hash";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match run(&args.iter().map(String::as_str).collect::<Vec<_>>()) {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("talorad: {e}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: &[&str]) -> Result<()> {
    match args {
        ["serve", "--config", file] => serve(&Config::load(&PathBuf::from(file))?),
        ["check", "--config", file] => {
            Config::load(&PathBuf::from(file))?;
            println!("{file} is valid");
            Ok(())
        }
        ["key"] => {
            let (key, hash) = new_key()?;
            println!("key:  {key}\nhash: {hash}");
            eprintln!("Give the key to the client and put the hash in the configuration file.");
            Ok(())
        }
        ["--version"] => {
            println!("talorad {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        _ => Err(USAGE.into()),
    }
}

fn serve(cfg: &Config) -> Result<()> {
    let watched = [Signal::Interrupt, Signal::Terminate];
    let at = |e: std::io::Error| Error::new("signals", e);
    // Before any thread starts, so that every thread inherits it.
    signal::block(&watched).map_err(at)?;
    let server = Server::start(cfg)?;
    let scheme = if cfg.http.tls_cert.is_some() { "https" } else { "http" };
    eprintln!("talorad: storing in {}", cfg.data_dir.display());
    eprintln!("talorad: listening on {scheme}://{}", server.http_addr());
    if let Some(a) = server.sync_addr() {
        let tls = cfg.sync.as_ref().is_some_and(|s| s.tls_cert.is_some());
        eprintln!("talorad: receiving sync on {}://{a}", if tls { "tls" } else { "tcp" });
    }
    let got =
        kinetio::try_block_on(async { Signals::new(&watched)?.recv().await }).and_then(|r| r).map_err(at);
    eprintln!("talorad: stopping");
    server.stop()?;
    got.map(|_| ())
}
