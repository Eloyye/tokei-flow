//! Standalone offline developer CLI.
use std::io::{self, Write};
use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Result<Vec<_>, _> = std::env::args_os()
        .skip(1)
        .map(std::ffi::OsString::into_string)
        .collect();
    match args
        .map_err(|_| "expected UTF-8 arguments")
        .and_then(tokeiflow_inspect::run)
    {
        Ok(text) if writeln!(io::stdout().lock(), "{text}").is_ok() => ExitCode::SUCCESS,
        Ok(_) => ExitCode::FAILURE,
        Err(message) => {
            eprintln!("tokeiflow: {message}");
            ExitCode::from(2)
        }
    }
}
