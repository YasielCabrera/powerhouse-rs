# Build and distribute a desktop app

There are three ways to ship a desktop app. Choose one by what the app contains:

- **A product that uses Connect:** use [`ph-rs run HOST build --tauri`](#keep-the-powerhouse-shell). It builds the project around the published Powerhouse shell. It is the only route with a sign-in page, a tray and updates.
- **An app written in Rust:** use the native workspace, `ph-desktop`, with your own models, editors or window, and [`ph-rs bundle`](#package-an-application). It needs no web engine for native editors.
- **Development and small internal apps:** use [`ph-window`](#open-connect-in-a-desktop-window), through `ph-rs dev` or `ph-rs run HOST build` without `--tauri`. It shows a Connect site in a plain window.

| Feature                                                 | `ph-rs run HOST build --tauri`                                                  | `ph-rs run HOST build`, `ph-window`                         | `ph-desktop` and `ph-rs bundle`                               |
| ------------------------------------------------------- | ------------------------------------------------------------------------------- | ----------------------------------------------------------- | ------------------------------------------------------------- |
| Recommended for                                         | Products that use Connect                                                       | Development and small internal apps                         | Apps written in Rust                                          |
| User interface                                          | Connect                                                                         | Connect                                                     | Rust widgets, and React editors if you add them               |
| Name, icon, window title and size                       | Yes                                                                             | Yes                                                         | Yes                                                           |
| Sign-in page before the app opens                       | Yes                                                                             | No                                                          | No                                                            |
| Renown sign-in in the system browser                    | Yes                                                                             | Yes                                                         | Yes, and a local wallet and credential files without a browser |
| Tray icon, and an app that continues without its window | Yes                                                                             | No                                                          | No                                                            |
| Signed updates                                          | Yes                                                                             | No                                                          | No                                                            |
| `settings.json` for the person who uses the app         | [If the app has a sign-in page](#settings-of-the-person-who-uses-the-app)       | No                                                          | No                                                            |
| One window for each profile, also after a second start  | Yes                                                                             | [Yes](#start-log-and-error-message)                         | [Yes](#start-log-and-error-message)                           |
| Log file                                                | Yes                                                                             | [`logs` in the profile](#start-log-and-error-message)       | [`logs` in the profile](#start-log-and-error-message)         |
| Message when the app cannot start                       | On its page if the app has a sign-in page. Otherwise only in the log            | A dialog of the system                                      | A dialog of the system                                        |
| Documents that open from the file manager               | On Windows and Linux. [Not on macOS](#limits-of-the-published-shell)            | [`.phd` and `.phdm`](#open-documents-from-the-file-manager) | [`.phd` and `.phdm`](#open-documents-from-the-file-manager)   |
| Exports and other downloads                             | [Not on macOS](#limits-of-the-published-shell). Not tested on Windows and Linux | A save dialog                                               | A save dialog                                                 |
| Node in the installer                                   | Always                                                                          | Only with `--node-runtime`                                  | Only with `--node-runtime`                                    |

This recommendation is a decision of this project, and it can change. TypeScript has one route, the published shell.

## Try the example apps

Start with [Project Tracker](../crates/ph-tracker) for a full Rust application, or [Powerhouse](../crates/ph-desktop) for a document workspace with replaceable editors. Both persist signed edits locally. They can synchronize a drive with Rust or TypeScript Switchboard and continue working while disconnected.

![Project Tracker with cards in three columns](images/tracker.png)

## Start two clients

Use three terminals in the SDK checkout. Start the service first.

```sh
cargo run --locked -p ph-tracker --bin service -- --data-dir .server --starter
```

1. Copy the printed join command into the second terminal. It contains the actual drive ID and GraphQL endpoint.
2. Run that command in the third terminal with `--data-dir .second` appended. Each client needs its own directory, key, SQLite database and sync positions.
3. Use the cloud menu in the first window to go offline. Create a card and move it. Close that window, then edit a different card in the other window.
4. Reopen the first profile with `cargo run --locked -p ph-tracker`. Confirm the offline card survived. Reconnect and check the two changes in both windows.
5. Open [GraphiQL](http://127.0.0.1:4001/graphql) on the service and run `{ searchCards { total results { board card { title stage } } } }`.

For a single local board use `cargo run --locked -p ph-tracker -- --demo` in an empty profile. For the general workspace use `cargo run --locked -p ph-desktop -- --demo`. Desktop profile paths default to `.tracker` and `.powerhouse-desktop` during development. The demo flag seeds an empty profile once. Use a new directory to try a clean installation.

## Choose how much UI to own

| Integration                                         | Code you own                                                                | Where to start                                                                                                   |
| --------------------------------------------------- | --------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------- |
| A native document editor                            | An egui widget, draft handling and user actions                             | [Generated note editor](../crates/ph-cli/templates/editor.rs.in)                                                 |
| A whole native window                               | Navigation, layout, commands, conflict display and keyboard interaction     | [Tracker window](../crates/ph-tracker/src/desktop/mod.rs) and [board](../crates/ph-tracker/src/desktop/board.rs) |
| A React editor inside the native workspace          | An approved browser bundle with a declared document type                    | [Field Notes checklist](../examples/field-notes/app.tsx) and [file editor](../examples/field-notes/files.tsx)    |
| A full Connect window                               | A site ZIP or a Powerhouse desktop host, with optional per-user Switchboard | [Connect in a desktop window](#open-connect-in-a-desktop-window)                                                 |
| An independent application using its own UI toolkit | A Tokio runtime, client calls, subscriptions and orderly shutdown           | [Application guide](applications.md#use-an-embedded-or-remote-reactor)                                           |
| The same application in a browser                   | A Yew or React editor and a Connect configuration                           | [Connect guide](connect.md)                                                                                      |

Use `ph-rs init ../notes` to start a model and editor, or `ph-rs init --template tracker ../planner` for a full application. Both projects depend on [one revision or checkout of the SDK](install.md#what-the-project-depends-on). Pin the application and SDK revisions together.

`Desktop::model` registers a native code-first model. `Desktop::editor` accepts a factory. Implement `Editor::document_type` and `Editor::show`. Read `ctx.document` and submit edits through `ctx.dispatch_input`. It returns a ticket that tells whether the document took the edit. A `Draft` holds the text of a field until then, so a person does not lose a text that the model refuses. To change the open drive, send `Command::New`, `Folder`, `RenameNode`, `Move`, `Copy` or `RemoveNode` with `ctx.commands.track`. `Session::headless` runs an editor in a test without a window. Keep the revision that the user began editing so a remote change can trigger a choice to keep the draft or reload the document.

For a custom application use `Desktop::run_window` on the main thread. Its startup callback receives an open `Workspace`. The window factory receives a `Session`. The background task owns storage, sync, credentials and the command queue. Use the session to send commands and render snapshots. Avoid blocking the render thread on a database query. On exit the session stops network tasks and releases the store lease. See [session handling](../crates/ph-desktop/src/session.rs) and [the workspace commands](../crates/ph-desktop/src/workspace.rs).

## Use the look of Connect

A window of `ph-desktop` has the colors, the font, the icons and the controls of Connect at the pinned version, but it draws them with [egui](https://docs.rs/egui) and not with a web engine. For Connect itself in a window use [`ph-window`](#open-connect-in-a-desktop-window). Its built site with the default configuration is the reference for the look.

The person selects the light theme, the dark theme or the theme of the system in the settings, below the list at the left. These are the three themes of Connect, and the theme of the system is the default. The profile keeps the choice. Your own window can show the same switch with `theme::theme_switch`, and it applies the choice with `Look::apply`. `Command::Look` saves it, and `data.prefs.look` has the saved one.

Widgets of egui get the colors of the theme without more work. For your own drawing, read the colors in each frame, because the theme can change:

```rust
use ph_desktop::{egui::*, icons, theme::{self, Field, Tokens}};

fn show(ui: &mut Ui, name: &mut String) -> bool {
    let t = Tokens::of(ui);
    ui.label(theme::text("Name of the project", 14., t.muted_foreground));
    Field::new(name).icon(icons::HDD).hint("Drive name").show(ui);
    theme::primary(ui, format!("{} Create", icons::PLUS)).clicked()
}
```

- **Tokens:** the fields of `Tokens` have the names that Connect uses in its CSS, such as `background`, `muted_foreground` and `destructive`.
- **Controls:** the module `theme` has the buttons, fields, select, menus, tooltip, switch, checkbox, tabs, dialog and message of Connect.
- **Icons:** `icons` has each icon of Connect that has one color. An icon is a character of a font, so it can be a part of a text. An icon with more colors, such as `icons::DEFAULT_FILE`, is a list of such characters, each with its color. egui draws only the sizes that a window shows, and keeps them in the picture that it has for letters anyway.
- **Font:** the app contains Inter with all weights, for the same writing systems as Connect. For other writing systems it reads a font of the computer when a text needs it. Until the system gives the list of its fonts, the text shows boxes, and the window does not wait. `theme::weighted` sets the weight, for example 600. `RichText::strong` changes only the color.

An app that used an earlier version of the SDK needs these changes:

| Earlier                                                                                                             | Now                                                                                                                                                                                                                                                                                                             |
| ------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `INK`, `WHITE`                                                                                                      | `Tokens::of(ui).foreground`, `background`                                                                                                                                                                                                                                                                       |
| `MUTED`, `FAINT`                                                                                                    | `muted_foreground`                                                                                                                                                                                                                                                                                              |
| `LINE`, `TINT`, `PALE`                                                                                              | `border`, `muted`, `accent`                                                                                                                                                                                                                                                                                     |
| `GREEN`, `WARN`                                                                                                     | `primary` or `success`, `destructive`                                                                                                                                                                                                                                                                           |
| `theme::group()`                                                                                                    | `theme::group(ui)`                                                                                                                                                                                                                                                                                              |
| `ph_desktop::icons` with the names of Phosphor                                                                      | The names of Connect, such as `icons::TRASH`. `icons::ALL` lists them                                                                                                                                                                                                                                           |
| `egui_extras` image loaders                                                                                         | Install them in your own window. The SDK has no SVG images anymore                                                                                                                                                                                                                                              |
| `FontDefinitions::default()` with the fonts of egui                                                                 | It is empty. Use `Context::add_font` to add a font to the ones of the theme                                                                                                                                                                                                                                     |
| `Update::Synced` and `SyncError` after each exchange                                                                | They come only when something changed. Keep the last one of each channel. `refused` tells that the server does not permit the drive to this account                                                                                                                                                             |
| `Snapshot::operations` with the whole history                                                                       | It has the newest 50 operations, with the results of the time when they were stored: after a change of a group, `denied_reason` can be old until the background check of the document is done. For the others call `session.client.read().recent_operations(&key, snapshot.older.as_ref(), 50)` in a task, and again with `older` of its result until that is `None` |
| `Command::Connect`, `Account`, `Import`, `Export`, `Attach` and `SaveAttachment` one after the other with the edits | They run beside the edits. `Update::Jobs` has the ones that run, and `Command::Cancel` ends one. A `match` on `Update` needs an arm for `Jobs`. `Workspace::apply` still waits for the end                                                                                                                      |
| A `match` on `Update` without `Uploads` and `Told`                                                                  | `Uploads` has the files that go to a drive. Send `Command::Upload` to change them. `Told` has a short message for the person                                                                                                                                                                                    |
| `Update::Closed` when another program has the store | `Update::Writer` tells that, and also when the store does not answer. `Closed` now means that nobody works for the window any more. A `match` on `Update` needs an arm for `Writer` |
| `Snapshot::documents` and `visible` with a list of `Item`                                                           | They have shared lists of shared items: `Arc<Vec<Arc<Item>>>`                                                                                                                                                                                                                                                   |
| `Snapshot::folders` with nodes of a drive                                                                           | Each `Folder` has its node and the number of its files, and reads like the node                                                                                                                                                                                                                                 |
| `Command::Folder` stays where it is                                                                                 | It also opens the new folder                                                                                                                                                                                                                                                                                    |
| `Command::Location` with a folder that is gone gives an error                                                       | It opens the drive                                                                                                                                                                                                                                                                                              |
| `Update::Saved` as the end of the last error                                                                        | An error stays until the person closes it                                                                                                                                                                                                                                                                       |
| Tabs above each document for its editor, actions, history and state                                                 | An editor has the page alone, below the toolbar of Connect. The history is a page of its own, and the actions and the state are [for developers](#see-the-actions-and-the-state). Your editor gets a column of at most 848 points                                                                               |
| `Command::Rename` changes only the document                                                                         | It also changes the name that the document has in the open drive                                                                                                                                                                                                                                                |
| A window that is always light                                                                                       | It follows the system. Call `Look::Light.apply(ctx)` in the window factory to keep it light                                                                                                                                                                                                                     |

The colors, the font and the icons are generated from the TypeScript source, and the `source` profile fails when they no longer agree with it:

```sh
PH_TS_SOURCE=../powerhouse-reference node scripts/desktop-look.mjs           # write the files
PH_TS_SOURCE=../powerhouse-reference node scripts/desktop-look.mjs --check   # compare them
```

The pictures show the rest. This command takes the same screens of a built Connect site and of the native app, in both themes, and puts them side by side. It needs a built checkout, a display and Chrome, and no person:

```sh
cargo build --locked -p ph-cli -p ph-switchboard
target/debug/ph-rs connect build examples/field-notes -o target/field-site.zip
PH_TS_SOURCE=../powerhouse-reference node interop/look.mjs --site target/field-site.zip --output target/look
```

The windows of the native app stay hidden, so you can work on the computer in the meantime. `--screen NAME` and `--theme light` or `--theme dark` draw only a part. To compare with an earlier version of the app, keep its `target/debug/examples/look` and name it with `--program FILE`.

Known differences from Connect:

- Some dialogs and pages of the settings have more than in Connect, or another text, where this app does something else: the page of the packages, the inspector and the questions before a deletion.
- **Danger Zone** has the names of the drives as they are, because you type the name to delete a drive. Connect changes them to capitals there.
- The page of a document has [a few differences on purpose](#what-is-different-on-the-page-of-a-document).
- The page of a drive is always the general one. An app of a package for a drive is a web page, and the window does not open it.
- A name in the path of a drive gets shorter when the window is too narrow for all of them. In Connect the path covers the page below it.
- A dialog makes the strip at the left darker too, and its first field has the focus.
- The own picture of a drive has to be a PNG or JPEG file. Connect also shows SVG, WebP and GIF. The native app would need a large library for them, so such a drive has the icon of a drive without a picture.
- The popover of the account also has **Sign in again** after a sign-in ended. Connect signs you out then. [Sign in](#sign-in-to-the-native-app) has the other differences.
- In a narrow window the list of the settings is above their content. Connect keeps both side by side, and the content does not fit.
- Letters are drawn by egui and not by the browser, so a text can be up to half a pixel apart, and a little lighter on macOS. The background of the start screen can be one of 255 steps of color apart.
- The page of a React editor stays light in the dark theme.
- The message in the corner has Inter instead of the default font of the browser.

## Find your way in the window

The native window has the strip and the start screen of Connect. The strip at the left has the drives, **Create New Drive**, and below them **Home**, the account and **Settings**. In a window narrower than 640 pixels the strip is a bar at the bottom. The start screen has a tile for each drive and one for a new drive. The drive with the last change is the first one, as in Connect. The time when the change arrives on this computer decides, so a drive that you add from a server is the first one too. A change does not move a drive while you work: the window sorts them again when a drive comes or goes, and at the next start. A drive that also is on a server has another icon.

A drive can have its own picture: the `icon` in its state. The window loads it in a task when it shows the drive. It can be an `https:` address, or a `data:` address in base64. The request has no token, cookie or referrer. A file can have 2 MiB and 2,048 pixels in each direction. A drive without a picture, and one whose picture is not there yet or has an error, has the icon of Connect for such a drive. After an error the window tries again after five minutes. The offline mode loads no picture from the network.

After a restart the window shows the drive, the folder or the document that it showed before.

Some functions of this app have no place in Connect:

| Function                                                                                        | Where it is                                                                                                                     |
| ----------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| All documents, also the ones outside of a drive, and the search in them                         | **Settings**, **All documents**                                                                                                 |
| A new document outside of a drive, and a new one with restricted access                         | **Home**, then **Settings**, **All documents**, **New document**. While a drive is open, the new document goes into this drive  |
| Revision history, or **Manage access**, of a document that has an editor of a package           | The menu of its row in **Settings**, **All documents**. An editor of a package fills the page, and not each one has the toolbar |
| The actions and the state of a document                                                         | **Settings**, **Developer**. [They are off at first](#see-the-actions-and-the-state)                                            |
| Import a document archive                                                                       | **Settings**, **All documents**. You can also [drop files](#drop-files-on-a-drive) on the window                                |
| The state of the exchange with the servers, and **Sync now**                                    | **Settings**, **Sync**. If an exchange fails, also a message above the document                                                 |
| Offline mode                                                                                    | **Settings**, **Sync**, **Sync settings**                                                                                       |
| Connect with an address of `/graphql/r` and the ID of a drive, or with a collection of your own | **Settings**, **Sync**, **Sync settings**                                                                                       |
| Who can read and change a drive                                                                 | **Manage access** in the menu of its icon in the strip                                                                          |
| Move a document without a drag, or copy its ID                                                  | The menu of its row in **Settings**, **All documents**                                                                          |
| Theme                                                                                           | **Settings**, below the list                                                                                                    |
| Rename or delete a document or drive, or duplicate or download a document                       | The menu of its row or of its icon in the strip, with a right click or the button with three dots                               |

Every icon, tile and row can be reached with Tab and used with Enter or Space, and has a name for a screen reader. Escape closes the settings.

### Create, add and delete a drive

**Create New Drive** has the two tabs of Connect.

- **Create Drive** needs a name. The new drive is only on this computer.
- **Add Drive** takes the link of a drive, such as `https://example.com/d/my-drive`. The window asks the server half a second after your last key, and shows the errors of Connect below the field: for a wrong address, a server that does not answer, and a drive that is not there. You can close the dialog while it waits. Then select **Add drive** and **Confirm**. If the server does not permit the drive to you, a message asks you to log in. If you are signed in, it says that this account has no access. In offline mode the last step says that a new drive ends this mode for all servers.

**A server can refuse a drive that is already here,** for example because its owner took away your access. The same message is then in the place of the open drive. The cross leaves the drive out of the window until the account changes or you start the app again. In offline mode the app asks no server, so you can open the drive.

The drive and your edits stay on this computer, with the account that you use now. If [each account has its own documents](#documents-of-each-account), the message also says that, which Connect does not do: another account opens its own workspace, where this drive and your edits are not. Add the drive there again with its link. To take an edit with you that the server does not have, turn on the offline mode and export the document before you change the account.

To change the name of a drive, see where its data is or delete it, open the menu of its icon in the strip, or of its row in **Settings**, **All documents**, and select **Edit drive settings**. **Settings**, **Danger Zone** also deletes drives. Before each deletion you type the name of the drive. You then stay where you are, unless this drive was open.

These rules differ from the ones of Connect:

- A link needs `https`. A link with `http` works only for a server on the same computer. The app refuses a link with a user, a password or a query, because it would store them.
- This app always keeps a copy of a drive, so **Make available offline** is on and does not change.
- **Sharing settings** shows who can open the drive. To change it, use **Manage access**.
- If you delete a drive that also is on a server, the server keeps it for its other people. You cannot add this drive again on the same computer, unless you [clear the storage](#clear-the-storage). The deletion is a signed operation in the history of the drive, and a new exchange would send it to the server.
- **Delete** in the danger zone of the settings asks first. Connect deletes the drive at once.

### Work in a drive

The page of a drive has the parts of the drive explorer of Connect: the path with **Add new** for a folder, the folders, then the documents with **Create New Document**. A click opens a tile, and its three dots or a right click open its menu.

- **Create:** a new folder gets its name in the path and opens. **Create New Document** asks for a name and a type.
- **Rename:** the name becomes a field in its place. Enter or a click somewhere else keeps the new name, and Escape leaves the old one.
- **Move:** drag a tile to a folder, or to a name of the path. Near the upper or lower side of the page the drag also scrolls.
- **Duplicate:** the copy is in the open folder, with a name such as `Plan (copy) 1`. The copy of a folder has all of its content. You can go on with your work during a long copy, and cancel it. The drive shows the copy when all of its documents are there. After a cancel or an error the app deletes the documents that it copied until then. If it cannot, the message names them, and they are in **Settings**, **All documents**.
- **Delete:** a question comes first. For a folder it says how many documents the folder and the folders below it have. Like Connect, the page of a drive has no undo.
- **Download:** a document becomes a `.phd` file, and a folder a `.zip` file with the same folders. A document that cannot be read is left out, and the message counts it.

In a drive that also is on a server, each document has the small icon of Connect: a check when all servers have each edit, two arrows while an edit is on its way in one direction, or the sign of an error. A document that the connection leaves out has none. The window asks for this only for the tiles that it draws.

The keyboard does the same as the mouse. Connect has none of these keys:

| Key on a selected tile           | What it does                                      |
| -------------------------------- | ------------------------------------------------- |
| Enter                            | Open it                                           |
| F2                               | Rename it                                         |
| Delete, or Command and Backspace | Delete it, after the question                     |
| Copy or cut, then paste          | Duplicate it in the open folder, or move it there |

#### Drop files on a drive

While a drive is open, drop `.phd`, `.phdm`, `.zip` or `.phdoc` files on the window. They go to the open folder, one after the other, so that only one of them is in memory. A list in the corner shows the progress of each file, and stays until you close it. Beside an editor of a package it is lower and scrolls earlier, and the editor ends above it.

- **A document that is there already:** the folder has the same document, or one with the same name and type. The file waits. Select **Find resolution** and then **Create Copy**.
- **An ID that is in use:** if the document is in another place, or was deleted here, the file becomes a new document with another ID. This one and each copy have the content that the operations of the file give, without its history. In Connect such a document also gets the history.
- **An archive with folders,** such as the one from **Download as zip**: the app makes the folders again, and uses the ones that are there already. Such an archive can be larger than 64 MiB, but each document in it cannot, and it has at most 50,000 files.
- **The name:** the document gets the name of its file up to the first dot, as in Connect.
- **Cancel:** the cross of a file takes it off the list, and the cross of the list takes off all of them. A file that waits is not imported then. If the app is already storing the document, it ends this first. The document is then in the list of all documents, outside of the drive.

Without an open drive, a dropped document opens and stays outside of all drives.

An editor of a package gets the files that you drop on it. Nothing happens with those that it does not take. In Connect they go to the folder. Drop files for the folder on the bar at the left of the window.

A document of a newer version of its type than the installed one stays outside. A message names both versions and leads to the packages. The same happens for each other way to import a document.

#### What is different from Connect on purpose

A folder cannot go into a folder that it contains, which makes both unreachable in Connect. The question before a deletion also has the number of documents. The question about a document that is there already offers only a copy. Connect also speaks of a replacement, but has no button for it. A file that waits for its turn says **Waiting…**, where Connect says **Pending resolution** in red. A file of another type is on the list with the reason. Connect drops it without a message. The list is empty after a restart.

### Work in a document

A document opens with the toolbar of Connect above its editor. An editor of the app and one of a package have the same place and size on the page as in Connect.

| Part                 | What it does                                                                                                                                                                                                                   |
| -------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| Undo and redo        | Undo or repeat the last change of the scope `global`. A button without anything to do is gray                                                                                                                                  |
| **Download**         | Save the document as a `.phd` file                                                                                                                                                                                             |
| The name             | Click it to change it. Enter or a click somewhere else keeps the new name, and Escape leaves the old one. The drive gets the same name                                                                                         |
| **Update available** | Only for a document of an earlier version. It opens the question before the update                                                                                                                                             |
| The clock            | Open the revision history                                                                                                                                                                                                      |
| The Switchboard sign | Open the document on its server, in the system browser. Like in Connect, it does nothing for a document that is on no server. The address signs you in for ten minutes, so do not share it. A server without `https` works too |
| The cross            | Go back to the folder, or to the settings if you opened the document from there                                                                                                                                                |

On a Mac, Command+Z undoes and Shift+Command+Z repeats. On Windows and Linux, Ctrl+Z undoes, and Ctrl+Y or Ctrl+Shift+Z repeats. They also work while an editor of a package has the focus. A field for text keeps these keys, and so does an editor that uses them itself.

The toolbar that an editor of a package brings, `DocumentToolbar` of the design system, does the same things in this window. Its change of the name reaches the drive only if the recipe of the editor has `readDrive: true`. An editor can download only the open document, and it can open a dialog or the browser once in two seconds.

#### Read the revision history

The page has the ID, the state and the branch of the document at the top. Click the ID or the braces to copy them. The list at the right selects the scope. Each operation has its number, its type, the address of the person, the time, the check of its signatures and its error. A skip has a line of its own.

- **Details:** point at a part of an operation to see all of it. With the keyboard, Tab selects a part, and Enter opens and closes its details. In the details of a signature, `reason` says why the check failed.
- **Pages:** a page has 100 operations. Only the open page is in memory, so a history of 20,000 operations opens as fast as a short one.
- **Last Page:** the way to the oldest operations reads the ones between, in the background. The page shows how many it has read, and you can go somewhere else in the meantime.

Escape or the arrow closes the history.

#### When a document does not open as usual

| What you see                                                         | What the button does                                                                                                                                                                                    |
| -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **A newer version of this document type is installed**               | **Update document** asks first, and shows which fields come and go. Then it updates the document                                                                                                        |
| **Document type not supported**, and a line at the top of the window | No loaded package has the model. **Open package manager** opens the settings. **View** lists all such types, and **Try install again** starts the app again, because it loads its packages at the start |
| **Document version not supported**                                   | The document is newer than the model. Update the package                                                                                                                                                |
| **No editor available**                                              | The model is there, but no editor. The document stays complete, and you can still download it and read its history. Its menu in **Settings**, **All documents** has both                                |
| A message of the editor in the middle of the page                    | The editor stopped. Open the document again, or select another editor                                                                                                                                   |
| A dialog instead of the window                                       | The app could not open its documents. **Reload** starts it again                                                                                                                                        |

A message at the top of the window means that the app lost its store. It has the cases and the text of Connect:

| Message | When it comes | What to do |
| --- | --- | --- |
| **Lost connection to the reactor** | The part of the app that works with the documents stopped | **Reload** starts the app again |
| **Waiting for another window** | Another window or program took the documents of this profile, for example after the computer slept. Connect calls it another tab | Close the other one, then select **Reload** |
| **Local storage is unusable** | The store does not answer, for example because the disk is full or away. The app asks again, and the message goes when the store is back | Wait, select **Reload**, or start with an empty store: **Clear storage** asks first |

Connect also has a message for a worker that did not load, and one for tabs with different versions. The native app opens no window without its documents: a dialog gives the reason. One profile has only one window, so there are no different versions.

A server that does not answer is not in this message, as in Connect. The documents are on your computer, so you can continue. The icon beside a document shows that a server does not have it yet, and **Settings**, **Sync** has the reason.

#### See the actions and the state

Developers can turn on **Settings**, **Developer**, **Show the actions and the state of each document**. Each document then has three tabs:

- **Editor:** the page as it was.
- **Actions:** send an action of the model with your own input.
- **State:** the state of each scope as in the state viewer of Connect, and above it the timeline. Each bar of the timeline is one hour with changes. Click a bar to see the state after this hour, and click it again to come back to the present.

The switch is off at first, and only for the person who turns it on. The timeline reads the whole history in the background. While a document with a long history changes, its newest bars can come some seconds later.

#### What is different on the page of a document

- Connect has no switch for the actions and the state. There, each editor decides if it shows them.
- The line about a missing model and the message about a connection move the page down. In Connect they cover the top of it.
- A row of the history in a narrow window has three lines. In Connect its parts cover each other.
- Connect shows the local time with the letters UTC. This page has the true UTC time.
- Connect shows each signature as verified without a check. This page checks each one, so a bad signature is red.
- An error on the page of the history has **Try again**.
- The question before an update does not have the text that a package can give for each version. The models here do not carry it.
- The names in the state are in the order of the alphabet.

### Change the settings

**Settings** in the strip has the pages of Connect in the same order, then **Account**, **All documents**, **Sync** and **Developer**, which only this app has.

| Page                | What it has                                                                                                                                                               |
| ------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Package Manager** | The packages that run, with their version, publisher, document types and editors, and the ones that you can install                                                       |
| **Default Editors** | A choice for each document type that has two or more editors. The app remembers it. Connect has one choice, and only for the editor of document models                    |
| **Danger Zone**     | [Clear the storage](#clear-the-storage), or delete a drive                                                                                                                |
| **About**           | The version of the app, of the web view of the system and of each package, and the version of each server. A build with the variable `PH_GIT_HASH` also shows this commit. **Open Inspector** opens [the inspector](#look-into-the-store) |
| **Account**         | The address and the end of the sign-in, and [the sign-in without a browser](#sign-in-without-a-browser)                                                                   |

#### Install a package

The app installs only what its operator approved: the packages under `catalog` in the file of `--config`, or in `Config::catalog` of an app of your own. It downloads no other package. Each other package comes with the option `--package`, or from the configuration of the project.

The dialog names the package, its version and its source, because a package runs with the rights of the app and can read and change your documents. You can cancel the installation while it runs. A new model or editor works at once, without a restart. You can uninstall only a package that you installed here. For the others the page says why not.

#### Clear the storage

**Clear Storage** removes all documents, drives and files of the account that is signed in, or of the workspace without an account. The [others](#documents-of-each-account) stay. The app then starts again with an empty store. The question has the text of Connect, and says how many drives and documents exist only on this computer. Without a server they are gone. It also counts the documents with changes that no server has yet.

As in Connect, the keys of the account stay, and you stay signed in. The installed packages and your choices for the look and the editors stay too. The connections to servers go, so add your drives again.

The app can clear only a store in the folder of its profile. For a profile in memory and for a PostgreSQL or Hypercore store the page says so.

#### Look into the store

**Open Inspector** in **Settings > About** shows what the app keeps and what it does with it. As in Connect, everyone has this button. The inspector has the pages of Connect that apply to a store on this computer:

| Page of Connect | In this app | Reason |
| --- | --- | --- |
| **Database** | Yes, only to read | A change in a table would go around the history of the documents, so **Import** and **Export** are missing |
| **Remotes** | Yes | The connections to servers, with their dead letters |
| **Queue** | Yes | The jobs that change documents |
| **Integrity** | Yes | A comparison of a document with its history |
| **Processors** | No | Only an app with its own services has processors. The [inspector of its Switchboard](operations.md#view-a-server-in-reactor-monitor) shows them |
| **Catch-up** | No | It shows how far the processors are |
| **Worker** | No | The page of Connect has a worker in the browser. This app has none |

- **Database** has the tables of a SQLite file. For another type of store the page says that it is not available here. It reads 25 rows at a time and counts the rows only once for each table and filter, so a large table opens fast. A value ends after 1,000 characters. **Copy row** copies the whole row, and **Copy All** all rows of the filter up to 32 MB. `LIKE` does not distinguish between capital and small letters.
- **Remotes** has each server. **Pull** exchanges the changes with all servers now, and **Remove** ends the connection to one. To add a server, add its drive. **View** shows the versions that both sides know, the state of the connection and how many operations wait. There is no pause for one direction.
- **A dead letter** tells that a document stopped, and **View** shows its details. It has the actions that help:
  - The app cannot apply received operations, for example because it does not have the model. **Try again** applies them, for example after you installed the package. **Discard** drops them after a question, and the document goes on after them.
  - The server refused a document. **Try again** sends it again. The app also does this by itself.
  - The letter is only a report, for example of a failure at the server. **Discard** removes the report and changes no document.
- **Queue** shows at most 100 jobs, the running ones first, and the number of all jobs. **Pause** lets no new job start. The queue goes on when you close the inspector or open another page of it.
- **Integrity** compares what the app keeps of a document with a replay of its operations. Both **Rebuild** buttons do the same here: they replay the document and write its state again. The operations do not change.

The inspector reads only the page in front. When you close it, it stops its work and closes its connection to the file. Only a repair or a rebuild that you started goes on to its end.

## Share documents and files

In Powerhouse, create a drive and add a document to it. Paste the link of the drive in [**Add Drive**](#create-add-and-delete-a-drive), or give the `/graphql/r` endpoint and the ID of the drive in **Settings**, **Sync**, **Sync settings**. Use offline mode before moving between networks. A saved connection resumes on the next launch. A document outside the selected collection stays local. For authentication and credential enrollment follow the [private drive example](operations.md#enroll-a-client-and-synchronize-a-private-drive).

The window exchanges documents with each server on its own, so a server that does not answer delays neither the others nor your edits. It asks each server every 3 seconds. A large file moves beside the edits. A saved peer with another `intervalMs` than the default of 2000 has its own interval. After errors of a server the wait for this server doubles, up to one minute. **Sync now**, a change of the connection settings, or a change of the network of the computer ends the wait.

A drive link in the configuration of the app needs its server once, for the address and the ID of the drive. The window does not wait for it: it opens first and finds the server after that. If the server does not answer, the window tells you once and asks again with the same waits. Later starts use the stored answer and need no network.

**When a server erases a document, this app removes it too**, also if the app was offline or closed at that time. The document goes with its history, and with the attached files that no other document uses. An open document closes with a message that it has been erased, and an edit that the server does not have is lost. Only a server that shares the document can do this. See [the same rules for a browser](connect.md#when-a-server-erases-a-document).

Some commands take long: to connect to a server, to change the account, and to import, export, add or save a file. They run beside the others, and you can go on with your work. If one of them takes longer than a moment, a message in the corner shows it, and its cross cancels it. The result goes to the document or the drive that you started with. The window drops it if this document or drive is gone, or if you changed the account. Offline mode ends the commands that need a server. An import continues to write its document after you cancel it or change the account, once it has read the file. This document is then in the list of all documents, outside of the drive.

When you close the window, it saves your last edits, ends the exchanges and the slow commands, and is gone within two seconds. A copy that still runs first deletes the documents that it wrote, for at most ten seconds. The rest of a large import runs at the next start, and its document is then outside of the drive. Only an app with an [embedded server](#run-local-subgraphs-and-processors) can take longer: it first answers the requests that are already there, for as long as `server.drainSeconds` allows.

### Sign in to the native app

1. Select the account in the strip at the left, then **Connect**. The app opens the page of [Renown](https://www.renown.id) in your usual browser.
2. Sign in there, and approve this app.
3. Go back to the app. It continues when Renown has your approval.

The account then has your picture. Its popover shows the name of your Renown profile and your address. A click on the address copies it. **View on Etherscan** opens the page of the address in the browser, and **Disconnect** signs you out. The app keeps the sign-in for the next start, and asks Renown for your name and your picture again.

| What happens | Result |
| --- | --- |
| You go on in the app before you finish in the browser | You can work as before. A message in the corner says that the app waits, and its cross cancels the wait |
| You close the page in the browser, or never finish | The wait ends after five minutes with a message. Nothing changed, and you can select **Connect** again at once |
| The system opens no browser | A message says so, and you can use a wallet or a credential file. Windows does not always report it, and then the wait ends after five minutes |
| You select **Connect** again while the app waits | A new page opens, and only this one counts. An approval on an earlier page does nothing |
| You sign out while the app waits for the browser | The wait ends |
| You sign out, and the documents of the workspace without an account do not open, for example because another program uses them | A message gives the reason, and you stay signed in. Close the other program and try again. `ph-rs logout` with the same data folder signs out without the documents |
| You sign out while the app exchanges documents | The exchange ends. The changes that a server does not have yet stay in the workspace of the account, and go to the server after you sign in again |
| Your sign-in ends, because its date is over | You can read your documents. An edit and the servers ask you to sign in again, and the popover has **Sign in again** for that |

The app asks no other service for your account. Connect also looks for a name and a picture of your address in the Ethereum Name Service. To use another Renown service, for example one on your computer, start the app with `--renown-url <address>` or the environment variable `PH_CONNECT_RENOWN_URL`. An app of your own calls `Desktop::renown`.

#### Sign in without a browser

**Settings**, **Account** has a local encrypted wallet, an existing Web3 keystore and a credential file for the key of this app. An account from there has no name and no picture. A profile that exists only in memory has no sign-in. Keep backups of the key of the app, the encrypted wallet and its recovery material separately. Exports of documents do not have these keys.

#### Documents of each account

Each account has its own documents, connections to servers and open drive, as in the packaged site of Connect. What you make before you sign in stays in the workspace without an account. The app does not copy it to the account, and it is there again after you sign out. To take a document with you, export it and import it again, or put its drive on a server first. The theme, your choice of editors, the offline mode and the installed packages are the same for all accounts. An account keeps a package that you uninstalled in another one, because its documents can need it. A dialog that is open during the change closes.

The workspace of the first person is directly in the folder of the profile. The others are in `accounts/` there, and `accounts.json` tells whose documents the first ones are. A profile of an earlier version had one workspace for everybody. It stays with the account that is signed in when you start the new version, or without an account if nobody is. Another program that uses the same folder, such as `ph-rs`, opens only the first workspace, also for a [backup](operations.md#backup-and-recovery-drill). To back up the workspaces of all accounts, close the app and copy the whole folder.

Some apps have one workspace for all accounts: an app with a configured `actor`, with [subgraphs and processors of its own](#run-local-subgraphs-and-processors), with a store in PostgreSQL or Hypercore, or with [a window of its own](#choose-how-much-ui-to-own). There, a change of the account turns on the offline mode and closes the open document. Turn off the offline mode to connect as the new user.

Create a private document or use the sharing panel to manage scope permissions and group grants. Host permissions and the signed document policy each apply independently. Use the native attachment editor to add or save files. Uploading bytes and signing the action containing the typed `AttachmentRef` are distinct operations. The attachment cache synchronizes separately. Reconnect to fetch missing bytes. A document archive does not include its referenced binaries. Use [profile backups](operations.md#backup-and-recovery-drill) to preserve both.

An export suggests the name that Connect uses: `Name.<extension of the model>.phd`, for example `Rainfall log.sprint.phd`. Connect can import the file. A character that a file system refuses becomes `_`. When you select an existing file, the new one takes its place at once, and a failed save leaves the earlier file as it was. The same is true for a saved attachment.

The import dialog takes one document from a `.phd`, `.phdm` or `.zip` file, or from a `.phdoc` file of an earlier version of this workspace. A file that you drop on the window without an open drive works the same way. For a file that the system opens, [the app asks for a drive](#open-documents-from-the-file-manager). Another ending is refused with a message that names these four. To import an archive with folders, [drop it on an open drive](#drop-files-on-a-drive).

## Load an existing TypeScript package

The following example runs an actual TypeScript model and two React editors. The native Files model and other example models remain enabled. The package supplies Sprint. Prepare a new output directory on macOS, Windows or a Linux desktop with X11 or XWayland.

```sh
npm ci --ignore-scripts
cargo build --locked -p ph-cli -p ph-desktop
export PATH="$PWD/target/debug:$PATH"
ph-rs package import ./examples/field-notes target/journal \
  --discover --standalone --node-project "$PWD"
ph-rs package verify target/journal/powerhouse.json
ph-desktop --data-dir target/journal-data --demo \
  --package target/journal/powerhouse.json
```

Open **Desktop beta**, edit the sprint goal and add a task. Open **Release files**, add a file and download it. Reopen the same directory with the same package. To switch to the native editor, open **Settings**, **Default Editors** and select it for **Sprint**. The selection is remembered per model. An editor switch invalidates calls still queued for the previous editor.

- Node hosts the trusted server-side TypeScript model. [Wry](https://docs.rs/wry/0.58.2/wry/) embeds the client in the OS webview. Build `ph-desktop` with `--no-default-features` for native widgets alone. In that build import the model and register a native editor.
- The bridge uses the Powerhouse React providers. It supports the selected document, typed action creators, dispatch callbacks and rejection details, history pages, evaluation and undo information. Use explicit `readDrive: true` in an editor recipe to expose readable siblings in the active drive. A sibling is never a write target. The pages of a history come from one replay for each revision of the document, which does not delay an edit. A history that needs more than 128 MiB does not stay in memory, so each of its pages needs its own replay.
- The editor's `attachments: true` option enables `useAttachments()`. The native host binds each transfer to the active document and session. It rechecks typed references on reads and opens a native save dialog for downloads. The editor receives no filesystem path, key or public signing URL.
- A webview has no Node runtime, direct database connection or general network service. Access, identity and document administration stay in the shell. Port plugins that depend on private Connect internals to the documented hooks, or run them in the [browser application](connect.md). Only bundle reviewed code.

## Run local subgraphs and processors

For an application that owns the UI and the database, enable the `embedded` feature. The desktop workspace mounts the Switchboard services on the already open Reactor. This path needs no HTTP listener, second signing key or second database writer.

```sh
cargo run --locked -p ph-desktop --features embedded -- \
  --embedded --data-dir target/local-workspace --demo
```

Supply `--services service.json` for a Switchboard configuration including the node profile. Add `--package path/to/powerhouse.json` to load approved models, processors and subgraphs. Register local models on `Desktop`. The callback passed to `Desktop::embedded` receives the active runtime and returns a `ph_desktop::switchboard::Builder` with custom graphs or processors. Use `Workspace::embed` to compose these services directly.

The session and editor context expose a `GraphClient`. Call `execute("planning", query)` or `subscribe("planning", query)` for public data. Use `authenticated` or `subscribe_authenticated` when acting as the active account. Check GraphQL response errors separately from transport errors. Execute futures on the workspace executor. The session invalidates old handles across account changes and drains services before closing the store. See the [integration test](../crates/ph-desktop/tests/embedded.rs) with a real TypeScript processor and graph.

## Open Connect in a desktop window

Use this path for an existing Connect project or for a Rust web editor that shares a UI with the browser. [Build a site](connect.md#build-an-offline-board) first. The following runs a local site and its worker. Add `--services settings.json` to serve a Switchboard on the same loopback address.

```sh
cargo build --locked -p ph-cli -p ph-window
export PATH="$PWD/target/debug:$PATH"
ph-rs connect build examples/field-notes -o target/field-site.zip
ph-window --connect target/field-site.zip --data-dir target/field-profile
```

Create a local drive, choose **Add new**, add a **Sprint**, then reopen the same profile. The Rust launcher chooses a free port on first launch, records it under the profile and reuses it. A busy port or a changed installed asset stops the start with [a message](#start-log-and-error-message). A second start of the same profile shows the open window. Keep the profile, its window data and the webview's application data together. The worker and the optional Switchboard have separate stores. Connect a drive to replicate between them. The embedded-service API above is the option for sharing one database.

The window shows only its own `http://127.0.0.1:PORT` origin. A link to another site opens in the [system browser](#open-a-page-in-the-system-browser). Treat every bundled script and dependency as trusted. On macOS 14 and later the launcher selects a WebKit data store by profile directory. A private per-origin key file in the profile lets the dedicated identity worker wrap its signing key without persisting a structured clone of a `CryptoKey`. The native bootstrap passes the wrapping material to the fixed worker before the UI starts. No HTTP endpoint exports it. The origin's IndexedDB holds the sealed identity. Back up the profile securely. Moving or deleting either part can leave a profile inaccessible.

For an existing desktop host use a [portable host export](operations.md#run-a-host) or the name of a trusted project host. The site compiler takes the host settings and optional application code. `ph-rs run` is headless. `ph-rs dev` owns a native window alongside its member services, and [`--watch`](packages.md#reload-a-package-while-you-edit-it) reloads a package that you edit. Closing it drains the host. `ph-rs stop` requests the same shutdown. A development host on an explicitly ephemeral port gets a new web origin on the next run. Use a fixed port to retain development edits.

```sh
ph-rs dev desktop.json --app examples/field-notes --user-data target/dev --check
ph-rs dev desktop.json --app examples/field-notes --user-data target/dev --port 6411
ph-rs run desktop.json build --app examples/field-notes --locked -o target/desktop-install
```

The host profile supplies the name and application ID. `hosts/<host>/app.json` or `--app-json FILE` supplies a product name, reverse-domain identifier, square icon and optional `window` with title, dimensions, minimum size and resizability. Runner window values override matching fields. Override installer settings with `--name`, `--identifier` and `--icon`. The original shell's loading artwork and build settings stay outside this window. `fileAssociations` gives the installed app [its documents](#open-documents-from-the-file-manager). This native window has no sign-in gate, update feed or tray icon, and the build refuses a project that asks for one. Use [Connect's in-app sign-in](#open-a-page-in-the-system-browser) here. For the other features, [`ph-rs run HOST build --tauri`](#keep-the-powerhouse-shell) is the only route.

To package a previously built site independently, run the following command after installing the packager. A `--window FILE` contains the window object alone. `--services FILE` includes a local service. Supply package manifests explicitly with `--package` for the server. The launcher assigns per-user storage and rejects external file paths in the distributed service configuration. Review all public assets, extension settings and service inputs for sensitive values before distribution.

```sh
ph-rs bundle crates/ph-window --locked --connect target/field-site.zip \
  --name "Field Notes" --identifier org.example.field-notes \
  -o target/field-window-install
```

### Open a page in the system browser

A page of the site has one native command, `window.phDesktop.openExternal(url)`. It has the name and the form of the command in the Powerhouse shell, so the sign-in of Connect uses it without a change. The promise resolves when the browser starts, and rejects with the reason when the app refuses the address.

- **Permitted addresses** are `https` pages, and `http` pages on `localhost` or a loopback IP address, for example a local Renown instance. The app refuses every other scheme, such as `file:` or `mailto:`, and an address that contains a user name or a password. A message at the bottom of the window names the refused address.
- **Only the site of the window** can use the command. A frame from another site cannot.
- **One click or key opens one page at most.** A second address for the same click is refused. After a refusal, the page can try again.
- **Links and `window.open`** to another site use the same command, so an editor needs no code for them. A script that changes `location` cannot leave the site and opens nothing.

Sign-in opens the page of Renown in the browser, and the window continues when the person has confirmed there. The account is still there after a restart. To use the account for local documents, the site needs a [`rustRenown` entry](connect.md#bind-an-account-and-trusted-peers), as in a browser.

### Save a download

Each download of the page opens the save dialog of the system, on macOS, Windows and Linux: an exported document, a folder as a ZIP, an attached file or any other link to a file. The dialog suggests the name that the page gives. The WebKitGTK of some Linux systems writes `_` for a space.

- The browser engine writes the file to a private temporary folder first, and the dialog opens when the download is complete. The app shows one dialog at a time.
- **Cancel** leaves no file.
- When you select an existing file, the new one takes its place at once. A failed save leaves the earlier file as it was.
- A message at the bottom of the window gives the reason when a download or a save fails.

The page has no `showSaveFilePicker`, so all systems use this dialog. Connect then exports through a normal download, as in a browser without that function.

On Linux the dialog needs a desktop portal or `zenity`. Without them the app saves nothing, and a message says what is missing.

## Keep the Powerhouse shell

A TypeScript desktop project may already rely on `app.json` features such as the sign-in page, loading artwork, file associations or signed updates. Add `--tauri` to build that project around the published `ph-desktop-shell` crate. The shell keeps its own windows and sign-in. Rust Switchboard and the Rust browser worker replace the Node services behind it.

|                       | `ph-rs run HOST build`                | `ph-rs run HOST build --tauri`                                                                               |
| --------------------- | ------------------------------------- | ------------------------------------------------------------------------------------------------------------ |
| Window                | `ph-window`, built in this repository | The published Tauri shell                                                                                    |
| Node in the installer | Only with `--node-runtime`            | Always. The shell starts its services through a Node sidecar, and sign-in uses Powerhouse's local-key helper |
| `app.json`            | Name, identifier, icon and window     | The complete file                                                                                            |
| Address               | Chosen on first launch                | Fixed at build time by `--port` or the host's `connect` port                                                 |

```sh
npm ci --ignore-scripts
ph-rs run desktop.json build --project ../my-project --app examples/field-notes \
  --tauri --port 6420 --locked -o target/shell-install
```

The build reads `hosts/<host>/app.json` and leaves the source project unchanged. It works in a temporary staging directory and never runs the project's npm scripts. `--format` selects `nsis` or `wix` on Windows, `deb` or `appimage` on Linux, and `app` or `dmg` on macOS. Linux also needs `libayatana-appindicator3-dev`, `librsvg2-dev`, `file` and `xdg-utils` for the build, and `dpkg-deb` for `deb`. The build changes the Debian package of Tauri: Node and the service are in the folder of the app, and not in `/usr/bin`. There, the package manager refuses them next to the Node of Debian or a second app of this kind. A precompiled `--connect` site must use the same port and sign-in setting, otherwise the build stops. The SDK pins the shell's Cargo dependencies. A project that selects its own shell source needs `--shell-lock FILE`. Keep the installed app on a real path, because Tauri refuses to find its resources through a symbolic link.

With `signIn` enabled, the shell creates or unlocks the wallet key and stores a credential for the browser's app key. Rust Switchboard starts only when that credential matches the selected account, chain and app name. A mismatch stops startup. GraphQL requests without a bearer token receive HTTP 401.

To produce updates, add `updates` with a public key and endpoints to `app.json`. Set `TAURI_SIGNING_PRIVATE_KEY`, its password and `PH_DESKTOP_RELEASE_URL`, then pass `--sign-updates`. The output's `updates` directory holds the signed archive and the platform feed. Upload them yourself. The CLI never publishes, and it withholds the signing key from builds without that flag. On Windows only an app from `nsis` can have updates, because the published release tool knows no `wix` installer. The build refuses the two together.

On macOS run `npm run test:tauri` with `PH_TS_SOURCE` set. The [suite](../scripts/verify-tauri.mjs) builds four installers in a temporary directory. It checks sign-in, a wrong password, a mismatched account, a signed edit across a restart, a guest launch and updates. On Windows and Linux it [installs and removes the apps](qualification.md#installers). There it checks the signature of an update, but installs none.

The [update check](../interop/tauri-update.mjs) has a disposable key and an HTTPS feed on loopback. Its certificate comes from no authority, so only the two test apps accept it. Your apps refuse such a feed. The app must ignore an older version. It must refuse a changed archive, an archive with another key, an old archive under a new version number, and a download that stops in the middle. Each time the old version keeps running with its documents. A second try then installs the update, the app restarts, and a document from before has the same state and history. Add `--release` for release builds of these two apps: `npm run test:tauri -- --release`.

#### Release an update

The app asks the feed 20 seconds after its start and then every four hours. It installs a newer version only after the person agrees. The new version uses the same data folder, so the documents stay. A failed check or download changes nothing, and the app asks again later. A person can thus stay on an old version for a long time.

Nobody has checked these steps with a hosted feed and a Developer ID or Windows certificate. Do them for a first release, on each platform that you support:

1. Keep the private key for updates and its password in a safe place with a backup. An installed app accepts only this key. If you lose it, people must install the next version themselves.
2. Raise `version` in the `package.json` of the project. An installed app ignores an equal or older version, so you cannot go back with the feed. Publish the earlier code under a higher number instead.
3. Set the variables for the [certificate](#sign-an-installer) and for updates. `PH_DESKTOP_RELEASE_URL` is the HTTPS address of the folder with the archives of this version. Build with `--sign-updates` on each platform.
4. Install the **previous public** version on a clean computer, create a document, and leave the app open.
5. Upload the archives first and the feed files last. An app that reads the feed too early finds no archive.
6. Open the address of the feed and each archive address in it from another network. Both must answer over HTTPS without a sign-in.
7. Start the previous version. Accept the update, and disconnect the network during the download. The app must keep working. Connect again and accept once more.
8. Check that the app restarts with the new version, that the document from step 4 opens, and that you can edit it.
9. On macOS run `spctl --assess --type execute --verbose APP` for the updated app. On Windows, look for your name as the publisher in the properties of the program.
10. Record the date, both versions, the platform and the result with your release. If a step fails, put the previous feed files back. Apps that did not update yet then stay on the old version.

### Settings of the person who uses the app

An app with `signIn` reads `settings.json` in its data folder at each start. The shell without a sign-in page does not read this file. These entries have an effect:

| Entry                                        | Effect                                                                                                                                    |
| -------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `automations`                                | `false` turns the workflow runtime off, also when the app has workflows of its own                                                        |
| `memory.workflowWorkerMb`                    | The memory limit of a workflow worker. Without the entry, the shell takes a sixteenth of the memory of the computer, from 512 to 2,048 MB |
| `logLevel`                                   | `error`, `warn`, `info`, `debug` or `verbose` for the service. The default is `info`                                                      |
| `telemetry.errorReports`                     | `true` permits the error reports that the publisher configured. Without it, the service sends none                                        |
| `renown.url`, `renown.switchboardUrl`        | The Renown instance for the sign-in and for the service                                                                                   |
| `startupTimeoutSeconds`, `window.closeQuits` | Used by the shell itself                                                                                                                  |

`memory.mainMb`, `memory.pgliteWorkerMb`, `concurrency.workflowRuns`, `registryUrl` and `telemetry.diagnostics` tune the TypeScript service. The log names each of them that the file contains, because they have no effect here.

The service also reads the [variables of the server](operations.md#execution-and-service-settings) from the environment. Some settings stay as the publisher built them, whatever the environment contains: the address and port, the data folder and database, the form in which the account is stored, the site, the replay rules, the permissions and the administrators. An app is also always the only server of its data, so the variables for [several servers](operations.md#several-servers-with-one-store) do nothing. The log names each variable that has no effect. The sign-in page alone selects the administrator.

Each app uses only the keys in its own data folder, also an app from `ph-rs bundle`. The keys and tokens of a server on the same computer do nothing in it: `PH_RENOWN_PRIVATE_KEY`, `PH_ACCOUNT_CREDENTIAL`, `PH_WORKFLOWS_SECRETS_MASTER_KEY`, `PH_ATTACHMENT_URL_SIGNING_SECRET`, `PH_METRICS_TOKEN` and `PH_RUN_DUE_TOKEN`.

`PH_PRIVACY_ENABLED=true` does have an effect. It stops the start of an app without an administrator or without `PH_PRIVACY_DEPLOYMENT_SECRET`, so that nobody believes that the app can erase documents.

### Limits of the published shell

The published shell, version 0.1.2, has two limits on macOS. Both are in the shell, so its TypeScript apps have them too.

- **An export gives no file.** The system webview cancels each download when the app does not handle it, and the shell does not. Connect shows no error.
- **A document that is opened from the Finder does not arrive.** macOS sends an open file as an event, and the shell reads only the arguments of the program. The app starts or comes to the front, without the document. Dropping the file on a drive in Connect works.

The project that `--tauri` generates cannot add these two functions, because the shell creates the window and runs the event loop itself. You have two ways around them:

- Build the app without `--tauri`, if it does not need a sign-in page, a tray or updates.
- Use your own copy of `ph-desktop-shell`. Add a handler with `on_download` where `src/lib.rs` creates the window. Set `shell.path`, or `shell.git` with `shell.rev`, in `app.json`, and pass the `Cargo.lock` of your copy with `--shell-lock`.

### Replace a TypeScript desktop app

An app with the same identifier uses the same data folder, also after an automatic update. The TypeScript app keeps its documents in `.ph/reactor-storage` there. The Rust app has another database and does not read that folder. If only the TypeScript store exists, the Rust service does not start and changes nothing. The window then shows the path of the folder and the command below. An app without local services has no database for these documents, so it starts without this check.

Do not publish a Rust build on the update feed of a TypeScript app until its users can do this import. The installed app has no automatic import.

1. Quit the app. Back up its data folder.
2. On a computer with the Rust SDK and its npm dependencies, run the command from the window. It names the settings file of the installed app and the data folder. Add each package that you built the app with.

   ```sh
   ph-rs --package path/to/powerhouse.json \
     --switchboard-config "/Applications/Example.app/Contents/Resources/stack/services.json" \
     import-desktop "$HOME/Library/Application Support/org.example.app"
   ```

   For an app from `ph-rs run HOST build` without `--tauri`, the command also has `--window`.

3. Start the app again.

The settings file is necessary. It has the [replay rules](operations.md#run-a-host) of the app, the import stores them in the database, and the app refuses a database with other rules. Set `node.documentDrive` in the services of the app, because the drives of a TypeScript app usually have that type.

The import needs Node 24 and uses the PGlite version that matches the store. It works on a temporary copy, so the TypeScript app can still open its documents. Operation IDs, timestamps, hashes and signatures stay the same, and the command compares every document with the original. If the import was killed, two folders stay: `ph-typescript-store-*` in the temporary folder of the system, and `switchboard-import-*` in the data folder of the app or in its folder `.ph`. The next import deletes both, but not those of an import that still runs. All documents arrive, or none. A document without a matching model stops the import, and the message names it. Add the package with its model, or leave such documents out with `--skip-unsupported`. The report lists them again.

A TypeScript host gives a configured drive an earlier document format, which Rust does not support. The import makes a new drive with the same address, name and folders for it, and adds the imported documents. The report shows both IDs under `newDrives`.

The import does not copy attached files, the application key or processor data. The report names the documents with attached files. After the change, only the earlier app and the backup of its folder have these files. Processors build their data again.

The documents of the browser side of the app are in a second store. The app offers to copy them in its window, as [a site does](connect.md#replace-a-typescript-site).

## Start, log and error message

`ph-window`, `ph-desktop`, the tracker and a project from `ph-rs init` start through one helper, [`ph_desktop::start`](../crates/ph-desktop/src/start.rs). An app that calls `start::run` and `Desktop::run_window` gets the same behavior:

- **One window for each profile.** A second start brings the open window to the front, also when it is minimized, and ends with success. A system can refuse the focus: Wayland always does, and macOS does it for a program that the person did not start from the Finder or the Dock. The app then restores the window and asks for attention in the dock or the taskbar. If the first window still starts, the second start waits for it. If the first window closes, the second start waits until its documents are written, and opens the profile. A window that does not answer for 60 seconds is an error. An app with `--memory` has no profile, so it can run many times.
- **A stop from outside.** Ctrl+C, `SIGTERM` and `ph-rs stop` close the window as a person does, also when it is minimized or covered. The local services stop, and the program ends with status 0. The window of `ph-rs dev` also closes when that program ends. If the window does not close in 10 seconds, the program ends with status 1. A file that the person already placed in a save dialog is completed first, also when that takes longer. `ph-rs dev` does not wait for it: it ends a window that is still there after 7 seconds. `ph-window` also closes when another program took its store. It then ends with status 1 and prints the reason.
- **A log file** in the profile, `logs/desktop.log`. A file of 1 MiB becomes `desktop.1.log`, and the app keeps three earlier files. The log has the start and the warnings of the app and its local services.
- **A message for a start error.** The dialog has the reason and the path of the log. The program ends with status 1. It prints the error to stderr too. A program in a terminal opens no dialog. On Linux the dialog needs `zenity`.
- **No console window** next to a release build for Windows. The program still prints to the terminal that started it, for example for `--help`. The attribute `windows_subsystem` in the binary does this, as in [the application entry](../crates/ph-desktop/src/main.rs).

A person can send the log to the publisher. It contains no console output of packages. A warning that can quote a document or an answer of a package has only its first part, with the note `(details left out)`. The app hides text that looks like a token or a key, and the user, password and query of each address. A start error has its full text, which can include paths on the computer. `RUST_LOG` and `LOG_LEVEL` do not change this log.

## Open documents from the file manager

An installed app can open `.phd` and `.phdm` files. Declare them, because no app does it by default. Three places have the same format as `fileAssociations` in `app.json`:

- **`ph-rs run HOST build`:** `fileAssociations` in `app.json`, or in the shell settings of the host profile.
- **`ph-rs bundle`:** `--file-associations FILE` with the list alone.
- **A project of your own:** `fileAssociations` in `[package.metadata.powerhouse.desktop]`:

```toml
[package.metadata.powerhouse.desktop]
fileAssociations = [{ ext = ["phd", "phdm"], name = "Field Notes document" }]
```

`description` and `mimeType` are optional. Without a `mimeType`, `phd` and `phdm` have the type of the TypeScript scaffold, `application/vnd.powerhouse.document+zip`. An app from `--tauri` can also declare other extensions. On Linux, give these a `mimeType`, or the desktop does not open them with the app. A Debian or Pacman package also adds this type to the system. Install an AppImage with a tool that adds it to the desktop. Without `--tauri`, the build refuses associations for `wix`, because cargo-packager 0.11.8 leaves them out of that installer.

The `nsis` installer makes the app the default one for these files, for the current user. Its entries have the name `<identifier>.<extension>`, for example `dev.example.notes.phd`. An update removes the entries that the new version no longer declares. The uninstaller removes all of them, and only when they start this installation:

- If another app had the extension before, it gets the extension back.
- If another app took the extension later, that app keeps it.
- If the user chose an app in Windows, that choice stays. The installer never changes it.

The apps and their installers register no type of link, so an address such as `phd://` does not open them.

A document that opens the app waits until the window is ready. When the app is already open, its window gets the document. `ph-desktop` and each app with `Desktop::run` show the dialog of Connect: it has the names of the files, a reason for each one that is not a document, and a choice of the drive. A document that the drive has already gets another name and **Rename and import**. Without a drive, the dialog offers to create one. In the tracker and in an app with a window of its own, `Desktop::run_window`, the document goes into the current drive without a question. A site of your own must take the documents with `window.launchQueue.setConsumer`, as Connect does. macOS sends a document as an event. If a second copy of the app gets that event while the first one is open, the document does not reach the window. The path can also be an argument of the program, for example `ph-desktop "Rainfall log.sprint.phd"`. An app of your own passes its arguments to `Desktop::open`.

The app refuses each other type of file, a folder and a file of more than 64 MiB, and shows the reason in the window.

These apps have no update feed and no tray icon. `ph-rs run HOST build --tauri` is the only route for both. Otherwise, people install each new version themselves.

## Install and remove an app

| Installer    | For                         | App                                                                                                   | Rights of an administrator |
| ------------ | --------------------------- | ----------------------------------------------------------------------------------------------------- | -------------------------- |
| `nsis`       | The current user            | `%LOCALAPPDATA%\<product name>`                                                                       | No                         |
| `wix`        | All users                   | `C:\Program Files\<product name>`                                                                     | Yes                        |
| `deb`        | All users                   | `/usr/lib/<product name>` with `--tauri`, otherwise `/usr/lib/<program>`, and a program in `/usr/bin` | Yes                        |
| `appimage`   | The user who has the file   | One file. It needs FUSE 2, which is `libfuse2t64` on Ubuntu                                           | No                         |
| `app`, `dmg` | The user who copies the app | The app bundle                                                                                        | No                         |

An app keeps its documents and keys in another folder, one for each user:

| System  | With `--tauri`                               | Otherwise                                    |
| ------- | -------------------------------------------- | -------------------------------------------- |
| Windows | `%APPDATA%\<identifier>`                     | `%LOCALAPPDATA%\<identifier>`                |
| Linux   | `~/.local/share/<identifier>`                | `~/.local/share/<identifier>`                |
| macOS   | `~/Library/Application Support/<identifier>` | `~/Library/Application Support/<identifier>` |

**A removal keeps the documents.** A later installation with the same identifier opens them again. To delete them too, delete this folder after the removal. The `nsis` uninstaller of an app from `--tauri` also has a box to delete the data of the app. It is off, and a removal with `/S` leaves it off. This is a decision of this project, and it can change.

Two apps with the same product name use the same folder on Windows and have the same package name on Debian, so the second one replaces the first one. Give each app its own product name and identifier.

Without `--tauri`, an app of `ph-rs run HOST build` has a program with the name of its identifier, in lower case and with `-` for each dot: `org.example.Notes` has `org-example-notes`. The program, its folder in `/usr/lib` and its menu entry have this name, so several apps can be on one computer. An app of `ph-rs bundle PROJECT` has the `binary` of its `Cargo.toml`. In a new project of `ph-rs init` this is `<project>-desktop`, or `<project>` with `--template tracker`.

#### Give an existing project its own program name

A project of an earlier `ph-rs init` has the program `desktop`. It works as before, but Debian refuses a second package with the same program, and with `wix` the second app replaces the first one. Before you install two such apps on one computer, change one of them:

1. In `Cargo.toml`, set `binary` in `[package.metadata.powerhouse.desktop]` to a name of its own, such as `team-notes-desktop`.
2. Set `name` of the `[[bin]]` with the path `src/bin/desktop.rs` to the same name. Do not move the file.
3. Run `ph-rs run desktop`. The command stays the same. If a script calls Cargo with `--bin desktop`, change that name too.

Do not change `identifier`, because it names the folder with the documents. If the app is installed already with `nsis` or `wix`, remove it before you install the version with the new name. The documents stay. A `deb` or `pacman` package with the same product name replaces the earlier one.

#### Upgrade an app that has the program `ph-window`

Each app of an earlier version had the program `ph-window`. The documents, the settings and the sign-in stay in all cases, because their folder has the name of the identifier.

| Installer                | What to do                                                                                                                                                                                |
| ------------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `deb`, `pacman`          | Install the new version. It replaces the old one, if the product name is the same. After a change of the product name, first remove the old package                                       |
| `nsis`                   | Close the app and install the new version. The installer removes the old program and moves the file associations and the shortcuts. When the app is open, the installer stops and says so |
| `wix`                    | First remove the old version in the Windows settings. The new version does not find it, because Windows Installer took all these apps for one                                             |
| `app`, `dmg`, `appimage` | Replace the old file                                                                                                                                                                      |

A script that starts `ph-window` of an installed app needs the new name. `ph-window` of this repository keeps its name.

An installer without a certificate shows its user a warning about an unknown publisher. [Sign it](#sign-an-installer) before you give it to other people.

## Platform requirements

The Rust UI uses [eframe](https://docs.rs/eframe/latest/eframe/). On macOS install the Xcode command line tools. On Windows provide a working Rust MSVC toolchain and WebView2. An app without `--tauri` that has Rust widgets also needs a graphics driver with OpenGL 2.0 or later. A virtual machine or a remote session often has none. On Linux native editors work under X11 or Wayland. Wry requires X11 or XWayland, GTK 3 and WebKitGTK 4.1. A complete Connect site also needs an engine with the browser capabilities in the [Connect guide](connect.md). On Debian the development dependencies for a full workspace build include the following packages.

```sh
sudo apt-get install build-essential pkg-config libssl-dev libwebkit2gtk-4.1-dev \
  libgtk-3-dev libxdo-dev libegl1-mesa-dev libgl1-mesa-dev libgl1-mesa-dri \
  libxkbcommon-dev libxkbcommon-x11-0 libx11-dev libxcb1-dev libxi-dev \
  libxcursor-dev libxrandr-dev fonts-dejavu-core
```

## What the native app needs

One command builds the release program and measures it. It makes its own data in a temporary folder, uses no network, opens its window by itself and ends after about three minutes. It needs a display.

```sh
npm run measure:desktop                   # one run
npm run measure:desktop -- --repeat 3     # three runs, with the lowest and the highest value
npm run measure:desktop -- --check        # fail above the limits
```

These are the middle values of three runs on one MacBook Pro (Apple M4 Max, macOS 26) on 2026-12-24 and 2026-12-25, with the lowest and the highest value. Other programs ran at the same time, so the times vary more than the rest. "Before" is the app of the same day without the look of Connect and without the changes below.

| Number                                                | Before                    | Now                       |
| ----------------------------------------------------- | ------------------------- | ------------------------- |
| Size of the program                                   | 30.4 MB                   | 30.1 MB                   |
| Start until the first frame, with an existing profile | 395 ms (227 to 644)       | 264 ms (234 to 348)       |
| Memory after the start                                | 155.0 MB (154.7 to 155.3) | 122.4 MB (122.2 to 122.5) |
| Processor during a minute without input               | 0.05 % of a core          | 0.03 % of a core          |
| Frames during that minute                             | 0                         | 0                         |
| Start with a drive of 10,000 documents                | 4.2 s (3.6 to 6.1)        | 2.0 s (1.9 to 3.6)        |
| Memory with this drive                                | 334 MB (328 to 334)       | 183 MB (165 to 185)       |
| Memory at the end of a scroll through it              | 530 MB (476 to 535)       | 397 MB (396 to 397)       |
| Memory 10 seconds later                               | not measured              | 196 MB (195 to 198)       |
| Frame during this scroll                              | 51.8 ms                   | 0.2 ms                    |
| Slowest 5% of these frames                            | 55.8 ms                   | 0.3 ms                    |
| Start with a document of 20,000 operations            | not measured              | 374 ms (248 to 409)       |
| First page of its revision history                    | not measured              | 56 ms (49 to 107)         |
| Memory with this page open                            | not measured              | 140 MB (128 to 154)       |

- **Memory** is what the process alone uses, and on macOS the number of the Activity Monitor. About 72 MB of it are the buffers of the window on a display with two pixels per point. The additional memory of a scroll belongs to the graphics driver of macOS: about 24 buffers of 8 MB for the frames that it still draws. A scroll that is four times as long needs no more of them, and macOS takes them back within ten seconds. On Linux a scroll needs no additional memory.
- **Frame** is the work of the app for one frame, without the wait for the display.

The same computer ran the Connect site of `examples/field-notes` in [`ph-window`](#open-connect-in-a-desktop-window), with an empty profile:

| Number                                  | `ph-desktop`     | Connect in `ph-window`                                                                    |
| --------------------------------------- | ---------------- | ----------------------------------------------------------------------------------------- |
| Size of the program                     | 30.1 MB          | 60.8 MB, and 19.6 MB for the site                                                         |
| Second start until it is ready          | 0.3 s            | 4.3 s (4.1 to 6.3)                                                                        |
| Memory after the start                  | 122 MB           | 1,036 MB (1,012 to 1,040) in four processes: 424 MB for the program and 612 MB for WebKit |
| Processor without input                 | 0.03 % of a core | 0.13 % of a core (0.13 to 0.27)                                                           |
| Frames without input                    | 0                | 0 (0 to 8)                                                                                |

The last two numbers of `ph-window` are from 2026-12-30, from three runs of 30 seconds. A few frames can come from the system. A timer drew five frames in a second before, and the same runs needed 0.53 % of a core with it.

The app stays small for these reasons. Keep them in mind when you write an editor or a window:

- **It draws only when something changed.** An exchange with a server that brings nothing new does not wake the window. Do not call `request_repaint` in each frame. Linux has an exception: the web view of an editor of a package gets its turns from the window. While it is open, the window also draws without a change: up to 60 times a second while the page works, and less often while it is quiet. The first key, click or scroll after a pause can wait up to 100 ms. The same is true for `ph-window` there.
- **It draws only what a person sees,** and an edit reads only the changed document again. An editor of a package also gets only what changed: the page keeps the other documents and the models. The tree of the open drive stays in memory, so a new folder or a move in a drive of 10,000 documents reads as much as in a small one. A drive of the type `powerhouse/document-drive` keeps its tree in its state, so each change of such a drive reads all of it again.
- **A start reads only the open document and the drives,** for their pictures and the tree of the open one. For all other documents the lists need only three small records of each document: its times, its names and who may read it. Only a document with a rule that looks at its state also needs its latest state. The length of a history makes no difference. The system makes the window at the same time, except on Linux in an app with the web view. [A test](../crates/ph-desktop/src/catalog.rs) counts these reads.
- **It gives unused memory back.** An allocator keeps much of the memory that a start or a long scroll no longer needs. On Windows and on Linux with glibc, the app returns it after a start, a scroll, a click or a change, as soon as the window had no input for two seconds. This needs a few milliseconds at most, on a thread that does not draw. The window does not see the input in an editor of a package, but the web engine draws that page in processes of its own. [The numbers](#memory-that-the-app-gives-back) are below. A window of your own from `run_window` does not do this.
- **The Node process of a JavaScript package** starts only when a profile has such a package. It ends after a minute without a call, and the next call starts it again, which takes a part of a second. The new process accepts only the files that the app started with, so restart the app after an update of a package. To keep the process, set `idle` to `None` in the `runtime.loader.node` of your `Desktop`.
- **The web view of a React editor** exists only while its document is open. An app without such an editor never starts a web engine.
- **The fonts of the computer** are read only for a writing system that Inter does not have.
- **The program has no driver for PostgreSQL.** An app of your own that keeps its store there turns on the feature `postgres` of `ph-desktop`.
- **The program exports no functions.** The linker of macOS otherwise keeps the names of all of them, which are 4 MB here. An app of your own gets this with the same [build script](../crates/ph-desktop/build.rs).

On Ubuntu 24.04 (arm64, one run on a hosted computer, without a graphics card and with a display of one pixel per point) the same command gave 36.9 MB for the program on 2026-12-27, 55 MB of memory after the start, 118 MB with the large drive and also after the scroll, and 1.6 ms for a frame of the scroll. On 2027-01-01, with [the memory that the app gives back](#memory-that-the-app-gives-back), it was 88 MB with the large drive, 90 MB after the scroll and 88 MB ten seconds later.

**The program grew by 3 MB until 2026-12-30,** to 40.0 MB on Linux and 35.1 MB on macOS (31.8 MB on 2026-12-27). All of it is code of this project. It has eleven crates less than before, and no function of the project is in it twice to a noticeable extent. On macOS the Reactor needs 0.8 MB more, sync 0.7 MB, the runtime 0.4 MB, and the app itself 0.4 MB. Smaller crates and the tables for errors need the rest. In these days they learned to group commits, to erase documents at their peers, to go around damaged records, and to order changes of rights. The app uses the same Reactor as a server, so it has this code too. `--check` allows 5% more on Linux and 10% more on macOS.

On Windows 11 (build 26300) with an Intel Core i7-1165G7, its built-in graphics and a display of 1.25 pixels per point, the middle values of three runs on 2026-12-28 were these. Other programs used two of the eight threads all the time.

| Number | Windows |
| --- | --- |
| Size of the program | 41.9 MB |
| Start until the first frame, with an existing profile | 293 ms (265 to 707) |
| Memory after the start | 51.5 MB (51.4 to 51.7) |
| Processor during a minute without input | 0.36 % of a core (0.31 to 0.49) |
| Frames during that minute | 0 |
| Start with a drive of 10,000 documents | 1.3 s (1.2 to 1.4) |
| Memory with this drive | 97.2 MB (95.2 to 97.6) |
| Memory at the end of a scroll through it | 89.8 MB (87.8 to 90.2) |
| Memory 10 seconds later | 89.1 MB (83.5 to 89.7) |
| Frame during this scroll | 1.5 ms |
| Slowest 5% of these frames | 2.4 ms (2.4 to 2.5) |
| Start with a document of 20,000 operations | 287 ms (286 to 298) |
| First page of its revision history | 57 ms (52 to 63) |
| Memory with this page open | 54.4 MB (54.2 to 63.9) |

The start with the large drive and the three values of its memory are from 2026-12-29, after a start began to read [only small records](../crates/ph-desktop/src/catalog.rs) of the documents. The version before it needed 4.1 s (3.7 to 7.9) on the same data, and on the same day 92.4 MB, 84.9 MB and 80.0 MB. Both versions hold about 21 MB of data. The rest of the difference is free space that Windows keeps between the blocks of the heap.

Windows counts the time of a processor in steps of 15.6 ms, so its value without input is rough. A count of the processor cycles gave 0.2 %. About half of it is a thread of the graphics driver, which wakes about 70 times a second. The other half is the app, which looks four times a second whether another start of the same profile wants its window.

The nightly checks fail when the memory, the size or the number of frames is above its limit on Linux arm64 or macOS arm64. A limit is the measured value in [the file of the limits](../scripts/load/desktop.mjs) and 10 % more for the memory, or 5 % more for the size. On macOS it is 30 % and 10 %, because its memory varies more from run to run. Those values come from a hosted Mac, so `--check` can fail on a display with two pixels per point. Ten frames in the minute without input are permitted, because the system can ask for some. The times are printed and never fail, because hosted computers are slow in different ways. Change a limit only together with the reason for the growth.

### Memory that the app gives back

These are middle values with a drive of 10,000 documents, from GitHub's hosted computers on 2027-01-01. Each one ran all versions in turns. They have no graphics card, so Mesa draws the window, and on Windows and Linux its memory is part of the numbers. Compare the columns, and not these values with the tables above. Those tables are from before this change.

| Number | System | Before 2026-12-29 | Without this | Now |
| --- | --- | --- | --- | --- |
| Memory after the start | Windows | 76.6 MB | 81.6 MB | 75.9 MB |
| | Linux | 101.8 MB | 110.8 MB | 82.6 MB |
| | macOS | 79.7 MB | 98.4 MB | 95.6 MB |
| Memory 10 seconds after a scroll | Windows | 74.8 MB | 80.0 MB | 72.9 MB |
| | Linux | 101.8 MB | 110.8 MB | 82.9 MB |
| | macOS | 80.1 MB | 92.2 MB | 90.1 MB |
| Start | Windows | 2.1 s | 0.56 s | 0.56 s |
| | Linux | 1.6 s | 0.64 s | 0.63 s |
| | macOS | 1.2 s | 0.49 s | 0.45 s |

- **Before 2026-12-29** a start read all documents, which took longer and left less free space between the blocks that stay.
- **On macOS** this table has only the gain from smaller lists. The function of macOS for this, `malloc_zone_pressure_relief`, gave nothing back. The next table has the setting that does.
- **The segment heap of Windows** needs as little memory as this, but a frame of the scroll took 8 to 18% longer with it on each of eight computers. So the program does not ask for it.

On macOS `start::run` starts the program again at once, as the same process, with `MallocSpaceEfficient=1` in its environment. The allocator of macOS reads this only when a process starts, and then it gives free pages back at once. The second start takes the setting out of the environment, so the programs that the app starts do not get it. Apple does not document the setting. A macOS that does not know it ignores it, and the app then needs the memory of the first column. To run without it and without the second start, set `MallocSpaceEfficient=0`. This also helps with a debugger, which otherwise stops once at the second start.

These are middle values of 15 runs with the same drive on three of GitHub's hosted Macs (macOS 26), with the lowest and the highest value. All versions ran in turns:

| Number | Without the setting | Now | mimalloc 3.7.3 |
| --- | --- | --- | --- |
| Memory after the start | 95.5 MB (89 to 98) | 61.3 MB (55 to 62) | 115.4 MB (113 to 117) |
| Memory 10 seconds after a scroll | 89.8 MB (77 to 92) | 51.3 MB (50 to 53) | 83.4 MB (82 to 87) |
| Frame of the scroll | 43.5 ms (35 to 60) | 43.6 ms (35 to 61) | 43.0 ms (35 to 48) |

- **The start** takes 25 to 30 ms longer with this drive, 442 ms in place of 421 ms on one Mac and 375 ms in place of 346 ms on another, and about 10 ms longer with a small profile. These are from 40 starts of each version on each of the two.
- **Work that writes a lot** can need more processor time. To write a document of 20,000 operations took 2 to 11 % more on the three Macs, and a drive of 3,000 documents between 3 % less and 9 % more.
- **mimalloc** in place of the allocator of macOS needs more memory after the start, so the app does not use it.

## Package an application

Install [cargo-packager](https://docs.rs/cargo-packager/0.11.8/cargo_packager/) and the target platform's build tools. Build on the target OS. From the SDK checkout, with `ph-rs` on the path, use a new directory for each release.

```sh
cargo install cargo-packager --version 0.11.8 --locked
ph-rs bundle crates/ph-tracker --locked -o target/tracker-install
ph-rs bundle crates/ph-desktop --locked -o target/workspace-install
```

For a generated project run `cargo test --all-features` once to create its lockfile, then run `ph-rs bundle . --locked` inside the project. The CLI reads `[package.metadata.powerhouse.desktop]` in [Cargo.toml](../crates/ph-tracker/Cargo.toml). Set `binary` to an application target and `identifier` to a stable reverse domain name. `productName` controls the product label. An optional `features` array selects an explicit feature set. Set `packages` to project-relative manifest paths for reusable builds. Call `ph_desktop::launch` with `option_env!("PH_DESKTOP_BUNDLE")` in the binary as in [the application entry](../crates/ph-desktop/src/main.rs).

`--debug` selects a rehearsal build. The CLI uses dedicated Cargo profiles and writes the installer and `release.json` to the destination. Use `--name`, `--identifier` and `--icon` to override branding. The icon must be a square SVG or PNG. An installed app defaults to the platform's local data directory under the identifier. Changing the identifier selects a new profile. `--data-dir` overrides it.

To ship the Field Notes example with a local copy of Node, use the standalone manifest from above. Choose the matching platform binary and its license.

```sh
ph-rs --package target/journal/powerhouse.json bundle crates/ph-desktop \
  --name "Field Notes" --identifier dev.example.field-notes --locked \
  --node-runtime "$(node -p 'process.execPath')" \
  --node-license /path/to/node/LICENSE -o target/field-notes-install
```

The application embeds the receipts for the approved package archives and optional Node executable. On launch it verifies the resources, installs each package into a digest-specific directory in the user profile and checks it again on subsequent launches. If one file of such a directory is changed, empty or gone, the app never loads the directory. It moves it to `installed/damaged`, which keeps only the last one, or to a name such as `installed/damaged-1` while a program still uses the one before. Then it unpacks the approved archive of the installation again and writes a warning to its log. If the archive itself does not match its receipt, the app does not start. Then install an approved release again. Never repair a directory by changing its recorded digest.

After a successful start the app removes the directories of other versions. Each running version holds a lock on its own directories, and those stay. Versions from before these locks cannot show that they run, so the app removes their directories 30 days after it first finds them unused.

| Host    | Default format | Other CLI choices    | Test coverage                                                                                                          |
| ------- | -------------- | -------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| macOS   | `app`          | `dmg`                | `app` on Apple Silicon and Intel. `dmg` is not tested                                                                  |
| Linux   | `deb`          | `appimage`, `pacman` | `deb` and `appimage` on x64 under X11. The unpacked `deb` also on Debian 12 arm64. `pacman` and Wayland are not tested |
| Windows | `nsis`         | `wix`                | Both on x64. Windows on ARM is not tested                                                                              |

[The checks of the installers](qualification.md#installers) have the versions and dates.

Without a certificate the macOS bundle has an ad hoc signature, which is for local use, and the Windows installer has none. [Sign the installer](#sign-an-installer) before you give it to other people, and review the licenses of the dependencies. The CLI does not publish the installer. Run `npm run test:bundles` on macOS or Debian with the packaging tools available. Windows and an installed Debian package need `--install` and a disposable computer. The [acceptance test](../scripts/verify-bundles.mjs) starts the apps outside the source tree with Node absent from the shell path, exercises sync and webview behavior, and checks that the app replaces a modified installed file and never loads it.

### Sign an installer

`ph-rs bundle` and `ph-rs run HOST build`, with and without `--tauri`, sign with the certificate that the environment names. Without these variables the build works as before. An empty variable, and a certificate that is wrong or incomplete, stop the build before it compiles anything. A program without the signature of this certificate stops it at the end. The result names the certificate under `signature`.

This signature is not the one for [updates](#keep-the-powerhouse-shell). An app with updates needs both.

#### macOS

You need a membership in the Apple Developer Program and the command line tools of Xcode.

1. Create a **Developer ID Application** certificate in your [Apple developer account](https://developer.apple.com/help/account/certificates/create-developer-id-certificates/). Export it with its private key from Keychain Access as a `.p12` file with a password.
2. Create a team key for the App Store Connect API with the role Developer. Download the `.p8` file. Note the key ID and the issuer ID.
3. Set the variables and build.

   ```sh
   export APPLE_CERTIFICATE="$(base64 -i certificate.p12)"
   export APPLE_CERTIFICATE_PASSWORD='password of the .p12 file'
   export APPLE_API_KEY='key ID'
   export APPLE_API_ISSUER='issuer ID'
   export APPLE_API_KEY_PATH=/path/to/AuthKey.p8
   ph-rs bundle crates/ph-tracker --locked --format dmg -o target/tracker-release
   ```

4. Open the disk image and check the app in it. The first command must print `source=Notarized Developer ID`.

   ```sh
   spctl --assess --type execute --verbose=2 "/Volumes/Project Tracker/Project Tracker.app"
   codesign --verify --deep --strict --verbose=2 "/Volumes/Project Tracker/Project Tracker.app"
   ```

5. Download the disk image with a browser on a Mac that has never seen the certificate. Open the app there. Only this step shows what your users see.

The variables have the names that Tauri uses:

| Variable                                                  | Purpose                                                                                                                                        |
| --------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| `APPLE_SIGNING_IDENTITY`                                  | The name of a certificate in your keychain, or the one to select in `APPLE_CERTIFICATE`. `-` rehearses the same steps with an ad hoc signature |
| `APPLE_CERTIFICATE`, `APPLE_CERTIFICATE_PASSWORD`         | A `.p12` file in Base64, for a computer without the certificate                                                                                |
| `APPLE_API_KEY`, `APPLE_API_ISSUER`, `APPLE_API_KEY_PATH` | The key for the notary service                                                                                                                 |
| `APPLE_ID`, `APPLE_PASSWORD`, `APPLE_TEAM_ID`             | Another way to sign in to the notary service. The password is an [app-specific one](https://support.apple.com/102654)                          |

- The build imports `APPLE_CERTIFICATE` into a temporary keychain. It does not change your keychains or their settings.
- The file must contain the certificate chain, or the system keychain must have Apple's Developer ID intermediate certificate. Otherwise `codesign` cannot build the chain.
- Without a key for the notary service, the app is signed, and a warning says that macOS refuses it on other computers. A key without a certificate stops the build.
- With `--debug` the app gets no time stamp and is not sent to the notary service.
- `security` and `notarytool` take passwords as arguments, so another program of the same computer can read them while they run. The API key does not have this problem, because the argument is a path.

The build signs the native modules of packages first, then Node, then the app, then the disk image. It uses the hardened runtime. Only Node has an entitlement, `com.apple.security.cs.allow-jit`, because it compiles JavaScript while it runs. The web view needs none, because it runs in a process of the system. The Tauri tools give the entitlement to all programs of the app. Node then loads only native modules with the same certificate. This applies to a package that the user adds later. Signed native modules change the digest of a package, so `release.json` shows another one than the approved package.

#### Windows

Set `PH_WINDOWS_SIGN_COMMAND` to a program and its arguments, with `%1` in the place of the file. The build runs it for each `.exe`, `.dll` and `.node` file, for the uninstaller and for the installer. The command can call `signtool` or the tool of a signing service. The build splits it at spaces, so put a path with spaces into a script.

```powershell
$env:PH_WINDOWS_SIGN_COMMAND = "signtool sign /sha1 THUMBPRINT /fd sha256 /tr http://timestamp.digicert.com /td sha256 %1"
ph-rs bundle crates/ph-tracker --locked -o target/tracker-release
```

Then check the installer with `signtool verify /pa /v FILE`, or read the publisher in **Properties > Digital Signatures**. With `--tauri`, Node keeps the signature of its publisher if it has one.

#### What is tested

The tests on macOS use ad hoc signatures and a certificate that they create themselves. They check the order, the hardened runtime, the entitlements, `codesign --verify --deep --strict`, a start of the installed app with Node, a refusal by a stand-in for the notary service and that the list of keychains stays the same. Nobody has yet used a certificate from Apple, the notary service, or a certificate for Windows with this build.

### License notices

An installer contains `powerhouse-LICENSE` with the AGPL-3.0-only text for the SDK, and `THIRD-PARTY-LICENSES.txt`. The build creates this list from `Cargo.lock`. It names each package that Cargo links into the program for the target system, with its version, license, source and license texts. Development and build dependencies are not in it. The npm packages inside the GraphQL page of the server come from [a list in the SDK](../crates/ph-api/assets/licenses.json). So do [the font and the icons](../crates/ph-desktop/assets/licenses.json) of the native app. An embedded Connect site has its own list, which also covers the bundled npm packages.

The build prints a warning for each package without license information, and the list starts with these packages. A prebuilt file or an approved package archive that you add with `--package` or `--wasm` is always one of them, because it does not say what it contains. The packages inside the sign-in helper of the Powerhouse shell are there too. Check them before you distribute the build.
