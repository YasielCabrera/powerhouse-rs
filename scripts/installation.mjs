// Install and remove the installers of the checks as a person does, but
// without questions. This changes the computer: it adds apps, also for all
// users, and on Windows it says which app opens .phd files. Use a disposable
// computer, such as a runner of GitHub.
import assert from "node:assert/strict";
import { execFileSync, spawnSync } from "node:child_process";
import {
  chmodSync,
  copyFileSync,
  cpSync,
  existsSync,
  mkdirSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { homedir } from "node:os";
import { basename, join, resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";

const windows = process.platform === "win32";
const system = (...path) => join(process.env.SystemRoot ?? "", ...path);
const run = (program, args, options) =>
  execFileSync(program, args, {
    encoding: "utf8",
    timeout: 5 * 60 * 1000,
    stdio: ["ignore", "pipe", "inherit"],
    ...options,
  });

/** What a program gets on a computer without Node and developer tools. */
export function plainEnvironment(home) {
  const temporary = Object.fromEntries(
    ["TMPDIR", "TEMP", "TMP"].map((name) => [name, home]),
  );
  if (!windows) {
    const session =
      /^(DISPLAY|XAUTHORITY|DBUS_SESSION_BUS_ADDRESS|XDG_RUNTIME_DIR|WAYLAND_DISPLAY|GDK_BACKEND|LIBGL_ALWAYS_SOFTWARE)$/;
    return {
      ...Object.fromEntries(
        Object.entries(process.env).filter(([name]) => session.test(name)),
      ),
      PATH: "/usr/bin:/bin",
      HOME: home,
      ...temporary,
    };
  }
  const env = Object.fromEntries(
    Object.entries(process.env).filter(
      ([name]) => !/^(PH_|NODE|NPM_|CARGO|RUST|TAURI_|PATH$)/i.test(name),
    ),
  );
  return {
    ...env,
    PATH: [system("System32"), system()].join(";"),
    ...temporary,
  };
}

/** The folder where an app keeps its documents without other settings. */
export function profile(identifier, home, tauri = false) {
  if (windows)
    return join(process.env[tauri ? "APPDATA" : "LOCALAPPDATA"], identifier);
  const folder =
    process.platform === "darwin"
      ? "Library/Application Support"
      : ".local/share";
  return join(home, folder, identifier);
}

const hives = { HKCU: "HKEY_CURRENT_USER", HKLM: "HKEY_LOCAL_MACHINE" };
const reg = (...args) =>
  spawnSync(system("System32/reg.exe"), args, { encoding: "utf8" });
const value = (name) => (name ? ["/v", name] : ["/ve"]);
export const registry = {
  /** A value, or null. Without a name it is the default value of the key. */
  read(key, name = "") {
    // reg.exe describes a missing default value in the language of the user.
    const script =
      "ConvertTo-Json ([Microsoft.Win32.Registry]::GetValue($env:PH_KEY, $env:PH_VALUE, $null))";
    const [root, ...path] = key.split("\\");
    const PH_KEY = [hives[root], ...path].join("\\");
    const env = { ...process.env, PH_KEY, PH_VALUE: name };
    const shell = system("System32/WindowsPowerShell/v1.0/powershell.exe");
    const text = run(shell, ["-NoProfile", "-Command", script], { env });
    return JSON.parse(text.trim() || "null");
  },
  exists: (key) => reg("query", key).status === 0,
  write(key, name, data) {
    const { status, stderr } = reg(
      ...["add", key, "/f", "/d", data, ...value(name)],
    );
    assert.equal(status, 0, stderr);
  },
  remove: (key) => reg("delete", key, "/f"),
};

async function until(label, check) {
  for (let n = 0; n < 300; n++) {
    if (check()) return;
    await delay(200);
  }
  throw Error("Waited too long until " + label);
}

const classes = "HKCU\\Software\\Classes\\";
const command = (name) => classes + name + "\\shell\\open\\command";
/**
 * The associations of the current user on Windows. APPS has the class of each
 * extension of the installed app.
 */
export const associations = {
  /**
   * Give each extension to another app, as on a computer in use. LEFT is a
   * class that nobody uses. It begins with the identifier of the app.
   */
  others(extensions, left) {
    registry.write(classes + left, "", "Left over");
    const names = { earlier: "Example.Earlier", later: "Example.Later" };
    for (const name of Object.values(names))
      registry.write(command(name), "", "other.exe");
    for (const ext of extensions) {
      registry.write(classes + "." + ext, "", names.earlier);
      const list = classes + "." + ext + "\\OpenWithProgids";
      registry.write(list, names.earlier, "");
    }
    const taken = new Set();
    return {
      /** The user installs one more app for EXT. */
      takes(ext) {
        taken.add(ext);
        registry.write(classes + "." + ext, "", names.later);
      },
      /** After the removal the other apps have what they had. */
      check(apps) {
        for (const [ext, name] of Object.entries(apps)) {
          const owner = taken.has(ext) ? names.later : names.earlier;
          assert.equal(registry.read(classes + "." + ext), owner);
          assert(!registry.exists(classes + name), name + " is still there");
          const list = classes + "." + ext + "\\OpenWithProgids";
          assert.equal(registry.read(list, names.earlier), "");
          assert.equal(registry.read(list, name), null);
          assert.equal(
            registry.read(classes + "." + ext, name + "_backup"),
            null,
          );
        }
        for (const name of Object.values(names)) {
          assert.equal(registry.read(command(name)), "other.exe");
          registry.remove(classes + name);
        }
        for (const ext of extensions) registry.remove(classes + "." + ext);
        assert.equal(registry.read(classes + left), "Left over");
        registry.remove(classes + left);
      },
    };
  },
  check(apps, program) {
    for (const [ext, name] of Object.entries(apps)) {
      assert.equal(registry.read(classes + "." + ext), name);
      assert.equal(registry.read(command(name)), `"${program}" "%1"`);
    }
  },
  /** Open the files of the installed app with another program of it. */
  point(apps, program) {
    for (const name of Object.values(apps)) {
      registry.write(command(name), "", `"${program}" "%1"`);
      registry.write(classes + name + "\\DefaultIcon", "", `"${program}",0`);
    }
  },
  /** No app had the extensions before, so nothing stays. */
  gone(apps) {
    for (const [ext, name] of Object.entries(apps))
      for (const key of ["." + ext, name])
        assert(!registry.exists(classes + key), key + " is still there");
  },
  /** Open FILE as a double click does, and find the program that got it. */
  async opens(program, file) {
    writeFileSync(file, "Not a document");
    const shell = system("System32/WindowsPowerShell/v1.0/powershell.exe");
    const env = { ...process.env, PH_FILE: file, PH_PROGRAM: program };
    const ask = (script) =>
      run(shell, ["-NoProfile", "-Command", script], { env }).trim();
    ask("Start-Process -FilePath $env:PH_FILE");
    let id = "";
    const opened = until("the app opens the file", () => {
      id = ask(
        "Get-CimInstance Win32_Process | " +
          "Where-Object { $_.ExecutablePath -eq $env:PH_PROGRAM -and " +
          "$_.CommandLine.Contains($env:PH_FILE) } | " +
          "ForEach-Object ProcessId",
      );
      return id !== "";
    });
    await opened.catch((error) => {
      const list = "Get-CimInstance Win32_Process | ForEach-Object CommandLine";
      console.error(ask(list));
      throw error;
    });
    run(system("System32/taskkill.exe"), ["/F", "/T", "/PID", id]);
  },
};

/**
 * Install FILE. Gives the folder with the programs, the folder with the other
 * files and a function that removes the app.
 */
export async function install(file, options) {
  // The folder of the other files on Linux has the name of the program or of
  // the product.
  const { format, product, binary, home, folder: name = product } = options;
  file = resolve(file);
  const program = binary + (windows ? ".exe" : "");
  const gone = (folder) =>
    until(folder + " is gone", () => !existsSync(folder));
  if (format === "app") {
    const app = join(home, "Applications", basename(file));
    cpSync(file, app, { recursive: true, verbatimSymlinks: true });
    return {
      program: join(app, "Contents/MacOS", binary),
      programs: join(app, "Contents/MacOS"),
      files: join(app, "Contents/Resources"),
      remove: async () => rmSync(app, { recursive: true }),
    };
  }
  if (format === "appimage") {
    mkdirSync(join(home, "Applications"), { recursive: true });
    const app = join(home, "Applications", basename(file));
    copyFileSync(file, app);
    chmodSync(app, 0o755);
    // The files inside, for a check that needs more than a start of the app.
    const inside = join(home, "inside");
    mkdirSync(inside, { recursive: true });
    run(app, ["--appimage-extract"], { cwd: inside, stdio: "ignore" });
    const usr = join(inside, "squashfs-root/usr");
    return {
      program: app,
      programs: join(usr, "bin"),
      files: join(usr, "lib", name),
      remove: async () => {
        rmSync(app);
        rmSync(inside, { recursive: true });
      },
    };
  }
  if (format === "deb") {
    const id = run("dpkg-deb", ["--field", file, "Package"]).trim();
    const apt = (...args) =>
      run("sudo", ["-n", "apt-get", "--yes", "--quiet", ...args], {
        env: { ...process.env, DEBIAN_FRONTEND: "noninteractive" },
      });
    apt("install", file);
    const files = "/usr/lib/" + name;
    const list = run("dpkg", ["--listfiles", id]).trim().split("\n");
    const own = list.filter((path) => path.startsWith(files));
    return {
      program: join("/usr/bin", binary),
      programs: list.includes(files + "/bin") ? files + "/bin" : "/usr/bin",
      files,
      remove: async () => {
        apt("remove", id);
        assert(own.length > 0);
        for (const path of [...own, "/usr/bin/" + binary])
          assert(!existsSync(path), path + " is still there");
      },
    };
  }
  if (format === "nsis") {
    const folder = join(process.env.LOCALAPPDATA, product);
    const key =
      "HKCU\\Software\\Microsoft\\Windows\\CurrentVersion\\Uninstall\\" +
      product;
    run(file, ["/S"]);
    await until("the app is there", () => existsSync(join(folder, program)));
    const command = registry.read(key, "UninstallString");
    assert.equal(command, `"${join(folder, "uninstall.exe")}"`);
    return {
      program: join(folder, program),
      programs: folder,
      files: folder,
      remove: async () => {
        // It continues in a copy of itself and ends at once.
        run(join(folder, "uninstall.exe"), ["/S"]);
        await gone(folder);
        await until("the app is not in the list", () => !registry.exists(key));
      },
    };
  }
  assert.equal(format, "wix");
  const folder = join(process.env.ProgramFiles, product);
  const log = join(home, "msi.log");
  const msi = (action) => {
    const args = [action, file, "/qn", "/norestart", "/l*", log];
    const { status } = spawnSync(system("System32/msiexec.exe"), args);
    if (status === 0) return;
    // The log is UTF-16, and the reason stands before "Return value 3".
    const text = existsSync(log) ? run("cmd", ["/c", "type", log]) : "";
    const end = text.indexOf("Return value 3");
    throw Error(
      `msiexec ${action}: ${status}\n${text.slice(0, end).slice(-3000)}`,
    );
  };
  msi("/i");
  return {
    program: join(folder, program),
    programs: folder,
    files: folder,
    remove: async () => {
      msi("/x");
      await gone(folder);
    },
  };
}

const shortcut = (script, env) =>
  run(
    system("System32/WindowsPowerShell/v1.0/powershell.exe"),
    [
      "-NoProfile",
      "-Command",
      "$link = (New-Object -ComObject WScript.Shell).CreateShortcut($env:PH_LINK); " +
        script,
    ],
    { env: { ...process.env, ...env } },
  ).trim();
/** The program that a shortcut starts. With PROGRAM, it starts that one. */
export function target(link, program) {
  if (program)
    shortcut("$link.TargetPath = $env:PH_PROGRAM; $link.Save()", {
      PH_LINK: link,
      PH_PROGRAM: program,
    });
  return shortcut("$link.TargetPath", { PH_LINK: link });
}

/** Shortcuts of the current user and of all users with the name of the app. */
export function shortcuts(product) {
  if (!windows) return [];
  const menu = "Microsoft\\Windows\\Start Menu\\Programs";
  return [
    join(process.env.APPDATA, menu),
    join(process.env.ProgramData, menu),
    join(homedir(), "Desktop"),
    join(process.env.PUBLIC, "Desktop"),
  ]
    .filter(existsSync)
    .flatMap((folder) =>
      readdirSync(folder, { recursive: true })
        .filter((name) => basename(name) === product + ".lnk")
        .map((name) => join(folder, name)),
    );
}
