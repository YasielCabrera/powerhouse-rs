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
/// Add the associations to the settings of cargo-packager.
pub(super) fn declare(
    list: &[FileAssociation],
    identifier: &str,
    work: &Path,
    config: &mut Value,
) -> Result<()> {
    if list.is_empty() {
        return Ok(());
    }
    let format = config["formats"][0].as_str().unwrap_or_default().to_owned();
    let mut entries = vec![];
    for item in list {
        let mime = item.mime_type.as_deref().unwrap_or(MIME);
        if format == "nsis" {
            // The registry has one namespace for the names of all apps, and
            // each extension needs its own.
            for ext in &item.ext {
                entries.push(json!({
                    "extensions":[ext],"mimeType":mime,"name":format!("{identifier}.{ext}"),
                    "description":item.description.as_ref().unwrap_or(&item.name)
                }));
            }
        } else {
            entries.push(json!({"extensions":item.ext,"mimeType":mime,"name":item.name}));
        }
    }
    config["fileAssociations"] = entries.into();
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
fn types(list: &[FileAssociation]) -> String {
    let mut text = String::from(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<mime-info xmlns=\"http://www.freedesktop.org/standards/shared-mime-info\">\n",
    );
    for item in list {
        // The check permits no character that XML reserves.
        let mime = item.mime_type.as_deref().unwrap_or(MIME);
        text += &format!(
            "  <mime-type type=\"{mime}\">\n    <comment>{}</comment>\n",
            item.name
        );
        for ext in &item.ext {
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
            declare(&list, "org.example.notes", dir.path(), &mut config)?;
            Ok(config)
        };
        let app = declared("app")?;
        assert_eq!(
            app["fileAssociations"],
            json!([{"extensions":["phd","phdm"],"mimeType":MIME,"name":"Field Note"}])
        );
        let windows = declared("nsis")?;
        for (entry, ext) in windows["fileAssociations"]
            .as_array()
            .unwrap()
            .iter()
            .zip(["phd", "phdm"])
        {
            assert_eq!(entry["extensions"], json!([ext]));
            assert_eq!(entry["name"], format!("org.example.notes.{ext}"));
            assert_eq!(entry["description"], "Field Note");
        }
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
        // An app without documents has the same settings as before.
        let mut plain = json!({"formats":["deb"]});
        declare(&[], "org.example.notes", dir.path(), &mut plain)?;
        assert_eq!(plain, json!({"formats":["deb"]}));
        Ok(())
    }
}
