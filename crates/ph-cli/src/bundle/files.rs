//! Tell the system which documents an installed app opens.
use anyhow::{Result, ensure};
use ph_host::window::FileAssociation;
use serde_json::{Value, json};
use std::{fs, path::Path};

/// The type of a document in an app of the TypeScript scaffold.
const MIME: &str = "application/vnd.powerhouse.document+zip";

pub(super) fn check(list: &[FileAssociation], format: &str) -> Result<()> {
    FileAssociation::validate(list)?;
    // The template of cargo-packager 0.11.8 reads a field that does not exist,
    // so the installer would have no association and no error.
    ensure!(
        list.is_empty() || format != "wix",
        "cargo-packager writes no file associations for wix. Use --format nsis"
    );
    Ok(())
}

/// Text in a string of an NSIS script.
fn quoted(text: &str) -> String {
    let mut out = String::from("\"");
    for c in text.chars() {
        match c {
            '$' => out += "$$",
            '"' => out += "$\\\"",
            c if c.is_control() => out.push(' '),
            c => out.push(c),
        }
    }
    out + "\""
}

/// Which script calls the associations.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Script<'a> {
    /// With the program of an earlier version of the app, if it had another one.
    Packager(Option<&'a str>),
    Tauri,
}

/// The part of an NSIS script that writes and removes the associations. The
/// registry has one namespace for the names of all apps, and each extension
/// needs its own. An empty list still removes the ones of an earlier version.
pub(super) fn nsis(list: &[FileAssociation], identifier: &str, script: Script<'_>) -> String {
    let (mut install, mut forget, mut write) = (vec![], vec![], vec![]);
    fn call(to: &mut Vec<String>, name: &str, args: &[&str]) {
        let args: Vec<_> = args.iter().map(|text| quoted(text)).collect();
        to.push(format!("  !insertmacro {name} {}", args.join(" ")));
    }
    for item in list {
        for ext in &item.ext {
            let class = format!("{identifier}.{ext}");
            let description = item.description.as_ref().unwrap_or(&item.name);
            // The scripts of both tools named the class after the kind of file.
            call(&mut install, "FILES_UNASSOCIATE", &[ext, &item.name]);
            call(&mut write, "FILES_ASSOCIATE", &[ext, &class, description]);
        }
        call(&mut forget, "FILES_FORGET", &[&item.name]);
    }
    let mut uninstall = vec![];
    call(&mut uninstall, "FILES_SWEEP", &[identifier]);
    install.extend(forget);
    install.extend(uninstall.iter().cloned());
    let replace = match script {
        Script::Packager(Some(earlier)) => include_str!("../../templates/earlier.nsh.in")
            .replace("__EARLIER__", earlier)
            .replace("__FORGET__", &install.join("\n")),
        _ => String::new(),
    };
    install.extend(write);
    let hooks = match script {
        // cargo-packager has a place for sections before its own, and no other.
        // Its section can still stop, and then there is no app to open.
        Script::Packager(_) => {
            r#"Section "-Associations"
__REPLACE__  !insertmacro FILES_INSTALL
SectionEnd
Function .onInstFailed
  ${IfNot} ${FileExists} "$INSTDIR\${MAINBINARYNAME}.exe"
    !insertmacro FILES_UNINSTALL
  ${EndIf}
FunctionEnd
Function un.onUninstSuccess
  !insertmacro FILES_UNINSTALL
FunctionEnd"#
        }
        Script::Tauri => {
            "!macro NSIS_HOOK_POSTINSTALL\n  !insertmacro FILES_INSTALL\n!macroend\n!macro NSIS_HOOK_POSTUNINSTALL\n  !insertmacro FILES_UNINSTALL\n!macroend"
        }
    };
    // NSIS reads a file without this mark in the code page of the computer.
    let text = include_str!("../../templates/associations.nsh.in")
        .replace("__INSTALL__", &install.join("\n"))
        .replace("__UNINSTALL__", &uninstall.join("\n"))
        .replace("__HOOKS__", hooks)
        .replace("__REPLACE__", &replace);
    format!("\u{feff}{text}")
}

/// Add the associations to the settings of cargo-packager. `earlier` is the
/// program that the app had before it got a name of its own.
pub(super) fn declare(
    list: &[FileAssociation],
    identifier: &str,
    earlier: Option<&str>,
    work: &Path,
    config: &mut Value,
) -> Result<()> {
    let format = config["formats"][0].as_str().unwrap_or_default().to_owned();
    if format == "nsis" {
        let file = work.join("associations.nsh");
        fs::write(&file, nsis(list, identifier, Script::Packager(earlier)))?;
        let include = format!("!include \"{}\"", file.display());
        config["nsis"] = json!({"preinstallSection":include});
        return Ok(());
    }
    if list.is_empty() {
        return Ok(());
    }
    config["fileAssociations"] = list
        .iter()
        .map(|item| {
            let mime = self::mime(item);
            json!({"extensions":item.ext,"mimeType":mime,"name":item.name})
        })
        .collect();
    if matches!(format.as_str(), "deb" | "pacman") {
        // Linux knows no type for these files until a package adds it.
        let file = work.join("mime.xml");
        fs::write(&file, types(list))?;
        let target = format!("usr/share/mime/packages/{identifier}.xml");
        config[&format]["files"] = json!({file.display().to_string():target});
        let database = json!("shared-mime-info");
        match config[&format]["depends"].as_array_mut() {
            Some(depends) => depends.push(database),
            None => config[&format]["depends"] = json!([database]),
        }
    }
    Ok(())
}
/// The type of the files. Without one in the settings, only documents have it.
pub(super) fn mime(item: &FileAssociation) -> Option<&str> {
    let mut ext = item.ext.iter();
    let documents = ext.all(|ext| matches!(ext.as_str(), "phd" | "phdm"));
    item.mime_type.as_deref().or(documents.then_some(MIME))
}

fn escaped(text: &str) -> String {
    let text = text.replace('&', "&amp;").replace('<', "&lt;");
    text.replace('>', "&gt;").replace('"', "&quot;")
}

/// The types of the files for the database of a Linux system.
pub(super) fn types(list: &[FileAssociation]) -> String {
    let mut text = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<mime-info xmlns=\"http://www.freedesktop.org/standards/shared-mime-info\">\n",
    );
    for item in list {
        let Some(mime) = self::mime(item).map(escaped) else {
            continue;
        };
        let name = escaped(&item.name);
        text += &format!("  <mime-type type=\"{mime}\">\n    <comment>{name}</comment>\n");
        for ext in &item.ext {
            let ext = escaped(ext);
            text += &format!("    <glob pattern=\"*.{ext}\"/>\n");
        }
        text += "  </mime-type>\n";
    }
    text + "</mime-info>\n"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_installer_gets_its_form_of_an_association() -> Result<()> {
        let list = vec![FileAssociation {
            ext: vec!["phd".into(), "phdm".into()],
            name: "Field Note".into(),
            description: None,
            mime_type: None,
        }];
        let dir = tempfile::tempdir()?;
        let declared = |format: &str| -> Result<Value> {
            check(&list, format)?;
            let mut config = json!({"formats":[format]});
            if format == "deb" {
                config["deb"] = json!({"section":"utils","depends":["libc6"]});
            }
            declare(&list, "org.example.notes", None, dir.path(), &mut config)?;
            Ok(config)
        };
        let app = declared("app")?;
        assert_eq!(
            app["fileAssociations"],
            json!([{"extensions":["phd","phdm"],"mimeType":MIME,"name":"Field Note"}])
        );
        let windows = declared("nsis")?;
        assert!(windows["fileAssociations"].is_null());
        let include = windows["nsis"]["preinstallSection"].as_str().unwrap();
        let file = include.split('"').nth(1).unwrap();
        let script = fs::read_to_string(file)?;
        for part in [
            r#"FILES_ASSOCIATE "phd" "org.example.notes.phd" "Field Note""#,
            r#"FILES_SWEEP "org.example.notes""#,
            // The class that the script of cargo-packager made.
            r#"FILES_UNASSOCIATE "phd" "Field Note""#,
            r#"FILES_FORGET "Field Note""#,
            "Function un.onUninstSuccess",
        ] {
            assert!(script.contains(part), "{script}");
        }
        // Nothing of an earlier program, because this app always had its own.
        assert!(!script.contains("/redef"), "{script}");
        let script = nsis(
            &list,
            "org.example.notes",
            Script::Packager(Some("ph-window")),
        );
        let section = script.split_once("Section \"-Associations\"").unwrap().1;
        let (replace, _) = section.split_once("!insertmacro FILES_INSTALL").unwrap();
        for part in [
            r#"Delete "$INSTDIR\ph-window.exe""#,
            r#"!define /redef MAINBINARYNAME "ph-window""#,
            r#"FILES_UNASSOCIATE "phd" "Field Note""#,
            r#"FILES_SWEEP "org.example.notes""#,
            "FILES_RESTORE",
        ] {
            assert!(replace.contains(part), "{script}");
        }
        assert!(!replace.contains("FILES_ASSOCIATE"), "{script}");
        assert!(declared("wix").unwrap_err().to_string().contains("nsis"));
        let debian = declared("deb")?;
        assert_eq!(
            debian["deb"]["depends"],
            json!(["libc6", "shared-mime-info"])
        );
        assert_eq!(debian["deb"]["section"], "utils");
        let (source, target) = debian["deb"]["files"]
            .as_object()
            .unwrap()
            .iter()
            .next()
            .unwrap();
        assert_eq!(target, "usr/share/mime/packages/org.example.notes.xml");
        let types = fs::read_to_string(source)?;
        for part in [MIME, "Field Note", "\"*.phd\"", "\"*.phdm\""] {
            assert!(types.contains(part), "{types}");
        }
        assert_eq!(
            declared("pacman")?["pacman"]["depends"],
            json!(["shared-mime-info"])
        );
        // The published shell accepts each name, and used it for the class.
        let odd = [FileAssociation {
            ext: vec!["csv".into()],
            name: "Table \"$5\"".into(),
            ..list[0].clone()
        }];
        let script = nsis(&odd, "org.example.notes", Script::Tauri);
        let name = r#""Table $\"$$5$\"""#;
        for part in [
            format!(r#"FILES_UNASSOCIATE "csv" {name}"#),
            format!("FILES_FORGET {name}"),
            format!(r#"FILES_ASSOCIATE "csv" "org.example.notes.csv" {name}"#),
            "!macro NSIS_HOOK_POSTUNINSTALL".into(),
        ] {
            assert!(script.contains(&part), "{script}");
        }
        // Another kind of file does not become a document of the system.
        assert!(!super::types(&odd).contains("mime-type"));
        // A version without documents gives up the files of the one before.
        let mut none = json!({"formats":["nsis"]});
        declare(&[], "org.example.notes", None, dir.path(), &mut none)?;
        let script = fs::read_to_string(dir.path().join("associations.nsh"))?;
        assert!(script.contains("FILES_SWEEP \"org") && !script.contains("FILES_ASSOCIATE \""));
        // An app without documents has the same settings as before.
        let mut plain = json!({"formats":["deb"]});
        declare(&[], "org.example.notes", None, dir.path(), &mut plain)?;
        assert_eq!(plain, json!({"formats":["deb"]}));
        Ok(())
    }
}
