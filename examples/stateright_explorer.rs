//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! CLI runner and Stateright Explorer web server for `dedalus-raft`.
//!
//! Usage:
//! - `cargo run --release --example stateright_explorer -- list`
//! - `cargo run --release --example stateright_explorer -- check <config> [--bfs|--dfs|--sim] [--threads N] [--depth D] [--max-states S] [--timeout-secs T]`
//! - `cargo run --release --example stateright_explorer -- explore <config> [localhost:3000]`

// An interactive CLI and Explorer runner writes reports to stdout/stderr.
#![allow(
    clippy::print_stdout,
    clippy::print_stderr,
    clippy::exit,
    clippy::cast_possible_truncation
)]

use std::time::{Duration, Instant};

use stateright::{Checker, Expectation, Model, UniformChooser};

#[path = "../tests/stateright/model.rs"]
mod model;
#[path = "../tests/stateright/node.rs"]
mod node;

use model::{ModelCfg, RaftModel};

#[derive(Clone, Copy)]
enum SearchMode {
    Bfs,
    Dfs,
    Sim,
}

fn default_threads() -> usize {
    std::thread::available_parallelism().map_or(1, std::num::NonZeroUsize::get)
}

fn print_usage() {
    eprintln!("Usage:");
    eprintln!("  stateright_explorer list");
    eprintln!(
        "  stateright_explorer check <config> [--bfs|--dfs|--sim] [--threads N] [--depth D] [--max-states S] [--timeout-secs T]"
    );
    eprintln!("  stateright_explorer explore <config> [addr]");
}

fn print_configs() {
    for cfg in ModelCfg::all_configs() {
        println!(
            "{:<26} nodes={} voters={:?} read_only={:?} clock={:?} max_term={} max_ticks={} props={} reads={} crashes={} xfers={} cfgs={} snaps={}",
            cfg.name,
            cfg.num_nodes,
            cfg.initial_voters.iter().map(|id| id.0).collect::<Vec<_>>(),
            cfg.read_only,
            cfg.clock_mode,
            cfg.max_term,
            cfg.max_ticks,
            cfg.max_proposals,
            cfg.max_reads,
            cfg.max_crashes,
            cfg.max_transfers,
            cfg.max_config_changes,
            cfg.max_compacts,
        );
    }
}

fn report_checker<C: Checker<RaftModel>>(
    cfg: &ModelCfg,
    checker: &C,
    elapsed: Duration,
    max_states: Option<usize>,
    max_depth_cap: Option<usize>,
    timeout_secs: Option<u64>,
) -> bool {
    let hit_state_cap = max_states.is_some_and(|cap| checker.state_count() >= cap);
    let hit_depth_cap = max_depth_cap.is_some_and(|cap| checker.max_depth() >= cap);
    let hit_timeout = timeout_secs.is_some_and(|secs| elapsed >= Duration::from_secs(secs));
    let exhausted = checker.is_done() && !hit_state_cap && !hit_depth_cap && !hit_timeout;
    println!(
        "=== {} === exhausted={} states={} unique={} max_depth={} wall={:.3}s",
        cfg.name,
        exhausted,
        checker.state_count(),
        checker.unique_state_count(),
        checker.max_depth(),
        elapsed.as_secs_f64(),
    );

    let mut all_ok = true;
    for prop in checker.model().properties() {
        let discovery = checker.discovery(prop.name);
        match (&prop.expectation, discovery) {
            (Expectation::Always | Expectation::Eventually, None) => {
                let status = if exhausted { "PASS" } else { "PASS(bounded)" };
                println!("  [{}] always    {}", status, prop.name);
            }
            (Expectation::Always | Expectation::Eventually, Some(path)) => {
                all_ok = false;
                let encoded = path.encode(checker.model());
                let actions = path.into_actions();
                println!(
                    "  [FAIL] always    {} (len={}, explorer=http://localhost:3000/#/steps/{})",
                    prop.name,
                    actions.len(),
                    encoded,
                );
                for (step, action) in actions.into_iter().enumerate() {
                    println!("    {:>2}. {action:?}", step + 1);
                }
            }
            (Expectation::Sometimes, Some(path)) => {
                let encoded = path.encode(checker.model());
                let actions = path.into_actions();
                println!(
                    "  [PASS] sometimes {} (len={}, path={})",
                    prop.name,
                    actions.len(),
                    encoded,
                );
            }
            (Expectation::Sometimes, None) => {
                all_ok = false;
                let status = if exhausted { "FAIL(unreachable)" } else { "UNFOUND(bounded)" };
                println!("  [{}] sometimes {}", status, prop.name);
            }
        }
    }
    all_ok
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let Some(cmd) = args.first().map(String::as_str) else {
        print_usage();
        std::process::exit(2);
    };

    match cmd {
        "list" => print_configs(),
        "explore" => {
            let Some(name) = args.get(1) else {
                print_usage();
                std::process::exit(2);
            };
            let Some(cfg) = ModelCfg::by_name(name) else {
                eprintln!("unknown config: {name}");
                print_configs();
                std::process::exit(2);
            };
            let addr = args.get(2).map_or("localhost:3000", String::as_str);
            println!("Serving Stateright Explorer for `{name}` on http://{addr}");
            let _ = RaftModel::new(cfg).checker().threads(default_threads()).serve(addr);
        }
        "check" => {
            let Some(name) = args.get(1) else {
                print_usage();
                std::process::exit(2);
            };
            let Some(cfg) = ModelCfg::by_name(name) else {
                eprintln!("unknown config: {name}");
                print_configs();
                std::process::exit(2);
            };

            let mut mode = SearchMode::Bfs;
            let mut threads = default_threads();
            let mut depth: Option<usize> = None;
            let mut max_states: Option<usize> = None;
            let mut timeout_secs: Option<u64> = None;

            let mut i = 2;
            while i < args.len() {
                match args[i].as_str() {
                    "--dfs" => mode = SearchMode::Dfs,
                    "--bfs" => mode = SearchMode::Bfs,
                    "--sim" => mode = SearchMode::Sim,
                    "--threads" => {
                        i += 1;
                        if let Some(v) = args.get(i).and_then(|s| s.parse().ok()) {
                            threads = v;
                        }
                    }
                    "--depth" => {
                        i += 1;
                        depth = args.get(i).and_then(|s| s.parse().ok());
                    }
                    "--max-states" => {
                        i += 1;
                        max_states = args.get(i).and_then(|s| s.parse().ok());
                    }
                    "--timeout-secs" => {
                        i += 1;
                        timeout_secs = args.get(i).and_then(|s| s.parse().ok());
                    }
                    other => {
                        eprintln!("unknown flag: {other}");
                        print_usage();
                        std::process::exit(2);
                    }
                }
                i += 1;
            }

            let mut builder = RaftModel::new(cfg.clone()).checker().threads(threads);
            if let Some(d) = depth {
                builder = builder.target_max_depth(d);
            }
            if let Some(s) = max_states {
                builder = builder.target_state_count(s);
            }
            if let Some(secs) = timeout_secs {
                builder = builder.timeout(Duration::from_secs(secs));
            }

            let start = Instant::now();
            let ok = match mode {
                SearchMode::Dfs => {
                    let checker = builder.spawn_dfs().join();
                    report_checker(&cfg, &checker, start.elapsed(), max_states, depth, timeout_secs)
                }
                SearchMode::Bfs => {
                    let checker = builder.spawn_bfs().join();
                    report_checker(&cfg, &checker, start.elapsed(), max_states, depth, timeout_secs)
                }
                SearchMode::Sim => {
                    let checker = builder.spawn_simulation(0, UniformChooser).join();
                    report_checker(&cfg, &checker, start.elapsed(), max_states, depth, timeout_secs)
                }
            };
            if !ok {
                std::process::exit(1);
            }
        }
        _ => {
            print_usage();
            std::process::exit(2);
        }
    }
}
