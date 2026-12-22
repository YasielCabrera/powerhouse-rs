use serde_json::{Value, json};
use std::{fs, process::Command};

#[test]
fn installed_ts_bin_and_local_conditional_entry_receive_original_arguments() -> anyhow::Result<()> {
    let dir = tempfile::tempdir()?;
    let package = dir.path().join("node_modules/@example/planner");
    fs::create_dir_all(&package)?;
    fs::write(package.join("package.json"),json!({"name":"@example/planner","type":"module","bin":{"view":"cli.ts","fail":"failure.mjs"}}).to_string())?;
    fs::write(package.join("value.ts"), "export const tag:string='ok';")?;
    fs::write(
        package.join("cli.ts"),
        r#"
        import {tag} from "./value.js";
        enum State { Ready, Done }
        const state: State = State.Done;
        console.log(JSON.stringify({tag,state,args:process.argv.slice(2),env:process.env.PH_TEST}));
    "#,
    )?;
    fs::write(package.join("failure.mjs"), "process.exit(9);")?;
    let exec = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_ph-rs"))
            .current_dir(dir.path())
            .env("PH_TEST", "present")
            .args(["package", "run"])
            .args(args)
            .output()
    };
    assert!(!exec(&["@example/planner"])?.status.success());
    assert!(
        !exec(&["@example/planner", "--bin", "fail"])?
            .status
            .success()
    );
    let bin = exec(&[
        "@example/planner",
        "--bin",
        "view",
        "--",
        "--help",
        "a b",
        "$HOME",
    ])?;
    assert!(
        bin.status.success(),
        "{}",
        String::from_utf8_lossy(&bin.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&bin.stdout)?,
        json!({"tag":"ok","state":1,"args":["--help","a b","$HOME"],"env":"present"})
    );
    fs::write(
        package.join("package.json"),
        json!({"name":"@example/planner","type":"module","exports":{".":{"import":"./cli.ts"}}})
            .to_string(),
    )?;
    let local = exec(&["./node_modules/@example/planner", "--", "direct"])?;
    assert!(
        local.status.success(),
        "{}",
        String::from_utf8_lossy(&local.stderr)
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&local.stdout)?["args"],
        json!(["direct"])
    );
    Ok(())
}
