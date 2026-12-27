//! The program that a client starts.
use anyhow::{Context, Result};
use serde_json::{Value, json};
use std::{
    io::Write,
    process::{Command, Stdio},
};

#[test]
fn a_line_that_is_no_message_does_not_end_the_program() -> Result<()> {
    let mut program = Command::new(env!("CARGO_BIN_EXE_ph-mcp"))
        .arg("--memory")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut input = program.stdin.take().context("no input")?;
    input.write_all(b"\xff\n\n{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"ping\"}\n")?;
    drop(input);
    let output = program.wait_with_output()?;
    assert!(output.status.success());
    let lines = String::from_utf8(output.stdout)?;
    let lines = lines.lines().map(serde_json::from_str::<Value>);
    let lines = lines.collect::<Result<Vec<_>, _>>()?;
    assert_eq!(lines[0]["error"]["code"], -32700);
    assert_eq!(lines[1..], [json!({"jsonrpc":"2.0","id":1,"result":{}})]);
    Ok(())
}
