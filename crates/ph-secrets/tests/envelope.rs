use anyhow::{Result, ensure};
use ph_secrets::MasterKey;
use std::{
    io::Write,
    process::{Command, Stdio},
};

#[test]
fn node_and_rust_share_envelopes_and_key_checks() -> Result<()> {
    // Generated test-only fixture. No deployment key or data from the host.
    let hex = "a2".repeat(32);
    let key = MasterKey::from_hex(&hex)?;
    let text = "résumé 🌎\n日本語";
    let input = key.to_typescript(text)?;
    let mut child=Command::new("node").args(["--input-type=module","--eval",r#"
        import {randomBytes,createHmac,createCipheriv,createDecipheriv} from 'node:crypto';
        import {readFileSync} from 'node:fs';
        const [hex,input,text,check]=JSON.parse(readFileSync(0));
        const key=Buffer.from(hex,'hex'), raw=Buffer.from(input,'base64');
        if(createHmac('sha256',key).update('reactor-workflow/secrets/key-check/v1').digest('hex')!==check)throw Error('key check');
        const d=createDecipheriv('aes-256-gcm',key,raw.subarray(0,12));
        d.setAuthTag(raw.subarray(12,28));
        if(Buffer.concat([d.update(raw.subarray(28)),d.final()]).toString()!==text)throw Error('decode');
        const iv=randomBytes(12);
        const c=createCipheriv('aes-256-gcm',key,iv);
        const out=Buffer.concat([c.update(text),c.final()]);
        process.stdout.write(Buffer.concat([iv,c.getAuthTag(),out]).toString('base64'));
    "#]).stdin(Stdio::piped()).stdout(Stdio::piped()).spawn()?;
    child
        .stdin
        .take()
        .unwrap()
        .write_all(&serde_json::to_vec(&(&hex, &input, text, key.check()))?)?;
    let result = child.wait_with_output()?;
    ensure!(result.status.success(), "Node failed");
    let other = String::from_utf8(result.stdout)?;
    assert_ne!(input, other);
    assert_eq!(key.from_typescript(&other)?.expose(), text);
    assert!(MasterKey::generate().from_typescript(&input).is_err());
    assert!(key.from_typescript("AA==").is_err());
    Ok(())
}
