use super::*;

fn read(os: &str, values: &[(&str, &str)]) -> Result<Option<Settings>> {
    Settings::read(os, &|name| {
        let (_, value) = values.iter().find(|(key, _)| *key == name)?;
        Some((*value).to_owned())
    })
}

#[test]
fn half_of_a_certificate_stops_the_build() {
    let refused = |values: &[(&str, &str)], reason: &str| {
        let error = read("macos", values).unwrap_err().to_string();
        assert!(error.contains(reason), "{error}");
    };
    assert_eq!(read("macos", &[]).unwrap(), None);
    refused(&[(IDENTITY, " ")], "APPLE_SIGNING_IDENTITY is empty");
    refused(&[(KEY[0], "")], "APPLE_API_KEY is empty");
    assert!(read("windows", &[(WINDOWS, "")]).is_err());
    assert_eq!(read("windows", &[(IDENTITY, "")]).unwrap(), None);
    assert_eq!(read("linux", &[(IDENTITY, "Studio")]).unwrap(), None);
    refused(&[(CERTIFICATE, "AAAA")], CERTIFICATE_PASSWORD);
    refused(
        &[(CERTIFICATE, "AAAA"), (CERTIFICATE_PASSWORD, "")],
        CERTIFICATE_PASSWORD,
    );
    refused(&[("APPLE_ID", "me")], "APPLE_PASSWORD, APPLE_TEAM_ID");
    let key = [
        ("APPLE_API_KEY", "K"),
        ("APPLE_API_ISSUER", "I"),
        ("APPLE_API_KEY_PATH", "key.p8"),
    ];
    refused(&key, "only a signed app");
    refused(
        &[key[0], key[1], (IDENTITY, "Studio")],
        "APPLE_API_KEY_PATH",
    );
    refused(
        &[key[0], key[1], key[2], (IDENTITY, "-")],
        "without a certificate",
    );
    let both = [
        ("APPLE_ID", "a"),
        ("APPLE_PASSWORD", "b"),
        ("APPLE_TEAM_ID", "c"),
    ];
    refused(
        &[&key[..], &both[..], &[(IDENTITY, "Studio")]].concat(),
        "either",
    );

    let Some(Settings::Apple { notary, .. }) =
        read("macos", &[key[0], key[1], key[2], (IDENTITY, "Studio")]).unwrap()
    else {
        panic!("expected a certificate")
    };
    assert_eq!(
        notary.unwrap().arguments(),
        ["--key-id", "K", "--issuer", "I", "--key", "key.p8"]
    );

    assert_eq!(read("windows", &[(IDENTITY, "Studio")]).unwrap(), None);
    assert!(read("windows", &[(WINDOWS, "sign.exe")]).is_err());
    assert!(read("windows", &[(WINDOWS, "%1")]).is_err());
    assert!(read("windows", &[(WINDOWS, "sign.exe /v %1")]).is_ok());
}

/// The start of a Windows program for 64 bits.
fn windows_program(signature: u32) -> Vec<u8> {
    let mut file = vec![0; 0x200];
    file[..2].copy_from_slice(b"MZ");
    file[0x3c] = 0x80;
    file[0x80..0x84].copy_from_slice(b"PE\0\0");
    file[0x98..0x9a].copy_from_slice(&[0x0b, 0x02]);
    file[0x12c..0x130].copy_from_slice(&signature.to_le_bytes());
    file
}

#[test]
fn a_command_that_signs_nothing_stops_the_build() {
    assert_eq!(has_signature(&windows_program(0)), Some(false));
    assert_eq!(has_signature(&windows_program(9000)), Some(true));
    assert_eq!(has_signature(b"an installer database"), None);

    let folder = tempfile::tempdir().unwrap();
    let program = folder.path().join("app.exe");
    let signer = |command: String| Signer {
        kind: Kind::Windows(command),
        debug: false,
    };
    // Any program that accepts a file and changes nothing.
    let idle = signer("rustc --version %1".into());
    fs::write(&program, windows_program(9000)).unwrap();
    idle.program(&program, false).unwrap();
    fs::write(&program, windows_program(0)).unwrap();
    let error = idle.program(&program, false).unwrap_err().to_string();
    assert!(error.contains("has no signature"), "{error}");
    let error = signer("rustc --secret-option %1".into())
        .program(&program, false)
        .unwrap_err()
        .to_string();
    assert!(error.starts_with("sign app.exe with PH_WINDOWS_SIGN_COMMAND"));
}

#[cfg(target_os = "macos")]
mod macos {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn text(program: &str, args: &[&str]) -> String {
        let output = Command::new(program).args(args).output().unwrap();
        String::from_utf8(output.stdout).unwrap() + &String::from_utf8(output.stderr).unwrap()
    }
    fn signature(args: &[&str], path: &Path) -> String {
        text(
            "/usr/bin/codesign",
            &[args, &[path.to_str().unwrap()]].concat(),
        )
    }
    fn keychains() -> [String; 2] {
        ["list-keychains", "default-keychain"].map(|name| text("/usr/bin/security", &[name]))
    }
    fn program(path: &Path) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, fs::read("/bin/echo").unwrap()).unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
    }
    fn certificate(folder: &Path, name: &str) -> String {
        let settings = format!(
            "[req]\ndistinguished_name=name\nx509_extensions=use\nprompt=no\n\
            [name]\nCN={name}\n[use]\nbasicConstraints=critical,CA:false\n\
            keyUsage=critical,digitalSignature\nextendedKeyUsage=critical,codeSigning\n"
        );
        fs::write(folder.join("settings"), settings).unwrap();
        for args in [
            "req -x509 -newkey rsa:2048 -nodes -keyout key -out cert -days 2 -config settings",
            "pkcs12 -export -inkey key -in cert -out file -passout pass:rehearsal",
        ] {
            let done = Command::new("/usr/bin/openssl")
                .args(args.split(' '))
                .current_dir(folder)
                .output()
                .unwrap();
            assert!(done.status.success(), "{done:?}");
        }
        base64::engine::general_purpose::STANDARD.encode(fs::read(folder.join("file")).unwrap())
    }
    /// An app with Node next to it, as cargo-packager arranges them.
    fn app(folder: &Path) -> (PathBuf, PathBuf) {
        let app = folder.join("Sample.app");
        let contents = app.join("Contents");
        let node = contents.join("Resources/powerhouse-node");
        program(&node);
        program(&contents.join("MacOS/sample"));
        let info = r#"<plist version="1.0"><dict><key>CFBundleExecutable</key><string>sample</string><key>CFBundleIdentifier</key><string>org.example.sample</string></dict></plist>"#;
        fs::write(contents.join("Info.plist"), info).unwrap();
        (app, node)
    }
    /// A standalone package with one native module.
    fn package(folder: &Path) -> PathBuf {
        program(&folder.join("node_modules/sharp/sharp.node"));
        fs::write(folder.join("node_modules/sharp/index.js"), "").unwrap();
        let mut artifacts = vec![];
        for name in ["package.json", "package-lock.json", "editor.js"] {
            let file = folder.join(name);
            fs::write(&file, "{}").unwrap();
            let sha256 = ph_packages::archive::file_digest(&file).unwrap();
            artifacts.push(json!({"path":name,"sha256":sha256}));
        }
        let manifest = folder.join("powerhouse.json");
        let content = json!({
            "formatVersion":2,"hostApi":1,"name":"sample","artifacts":artifacts,
            "nodeTree":NodeTree::capture(folder).unwrap(),
            "extensions":[{"kind":"editor","path":"editor.js","export":"Editor"}],
        });
        fs::write(&manifest, content.to_string()).unwrap();
        manifest
    }

    #[test]
    fn an_app_gets_the_certificate_without_a_change_to_the_keychains() {
        let folder = tempfile::tempdir().unwrap();
        let folder = folder.path();
        let before = keychains();
        let other = certificate(folder, "Another Studio");
        let data = certificate(folder, "Rehearsal Signing");
        let open = |identity: Option<&str>, password: &str| {
            let settings = Settings::Apple {
                identity: identity.map(str::to_owned),
                certificate: Some([data.clone(), password.into()]),
                notary: None,
            };
            Signer::open(settings, true)
        };
        let password = "rehearsal";
        let error = open(None, "not-this-one").err().unwrap().to_string();
        assert!(error.starts_with("import APPLE_CERTIFICATE"), "{error}");
        assert!(!error.contains("not-this-one"), "{error}");
        let error = open(Some("Somebody Else"), password).err().unwrap();
        assert!(error.to_string().contains("no identity found"), "{error}");

        let signer = open(None, password).unwrap();
        let (app, node) = app(folder);
        // Node still has another signature, also when it has a certificate.
        let other = Settings::Apple {
            identity: None,
            certificate: Some([other, password.into()]),
            notary: None,
        };
        let other = Signer::open(other, true).unwrap();
        for other in [None, Some(other)] {
            if let Some(other) = other {
                other.program(&node, true).unwrap();
            }
            let error = signer.app(&app).unwrap_err().to_string();
            assert!(error.contains("powerhouse-node"), "{error}");
        }
        signer.program(&node, true).unwrap();
        signer.app(&app).unwrap();
        for path in [&app, &node] {
            let shown = signature(&["-dvv"], path);
            assert!(shown.contains("Authority=Rehearsal Signing"), "{shown}");
            assert!(shown.contains("(runtime)"), "{shown}");
        }
        let rights = |path| signature(&["-d", "--entitlements", "-", "--xml"], path);
        assert!(rights(&node).contains("allow-jit"));
        assert!(!rights(&app).contains("com.apple.security"));

        let approved = package(&folder.join("package"));
        let archive = folder.join("package.zip");
        let receipt = signer.pack(&approved, &archive, folder).unwrap();
        let installed = folder.join("installed");
        unpack(&archive, &installed, &receipt.sha256).unwrap();
        let shown = signature(&["-dvv"], &installed.join("node_modules/sharp/sharp.node"));
        assert!(shown.contains("Authority=Rehearsal Signing"), "{shown}");
        let approved = ph_packages::verify(&approved).unwrap();
        assert_ne!(approved.digest().unwrap(), receipt.digest);

        // The seal of the app covers Node.
        fs::write(&node, "changed").unwrap();
        assert!(signer.check(&app).is_err());
        assert_eq!(keychains(), before);
    }

    #[test]
    fn a_refusal_of_the_notary_stops_the_build() {
        let folder = tempfile::tempdir().unwrap();
        let (app, _) = app(folder.path());
        let xcrun = folder.path().join("xcrun");
        let log = folder.path().join("log");
        let notary = |status: &str| {
            let script = format!(
                "#!/bin/sh\necho \"$@\" >> '{}'\n\
                [ \"$2\" != log ] || echo 'The signature is invalid.'\n\
                [ \"$2\" != submit ] || echo '{{\"id\":\"7\",\"status\":\"{status}\"}}'\n",
                log.display()
            );
            fs::write(&xcrun, script).unwrap();
            fs::set_permissions(&xcrun, fs::Permissions::from_mode(0o755)).unwrap();
            let apple = Apple {
                identity: AD_HOC.into(),
                keychain: None,
                notary: None,
                author: Default::default(),
                xcrun: xcrun.clone(),
            };
            let key = Notary::Key(["K", "I", "key.p8"].map(Into::into));
            apple.notarize(&key, &app)
        };
        notary("Accepted").unwrap();
        let asked = fs::read_to_string(&log).unwrap();
        let [submit, staple] = asked.lines().collect::<Vec<_>>()[..] else {
            panic!("{asked}")
        };
        assert!(submit.starts_with("notarytool submit /"));
        assert!(
            submit.ends_with(
                "app.zip --wait --output-format json --key-id K --issuer I --key key.p8"
            )
        );
        assert_eq!(staple, format!("stapler staple {}", app.display()));
        let error = notary("Invalid").unwrap_err().to_string();
        assert!(
            error.contains("Invalid") && error.contains("The signature is invalid."),
            "{error}"
        );
    }
}
