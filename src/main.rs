use std::process::ExitCode;

fn main() -> ExitCode {
    agent_wake::cli::run_from_env()
}
