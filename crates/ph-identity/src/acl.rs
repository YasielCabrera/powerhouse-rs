//! Windows access lists for private files and folders. They take the place of
//! the modes 0600 and 0700.
use crate::private::warn_unlimited;
use std::{
    fs::File,
    io::{Error, Result},
    os::windows::{
        ffi::OsStrExt,
        fs::OpenOptionsExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::Path,
    ptr::null_mut,
};
use windows_sys::{
    Win32::{
        Foundation::{
            ERROR_ACCESS_DENIED, ERROR_INVALID_ACL, ERROR_INVALID_FUNCTION, ERROR_INVALID_OWNER,
            ERROR_INVALID_PARAMETER, ERROR_INVALID_SECURITY_DESCR, ERROR_NOT_SUPPORTED,
            GENERIC_ALL, GENERIC_READ, GENERIC_WRITE, INVALID_HANDLE_VALUE, LocalFree,
        },
        Security::{
            ACCESS_ALLOWED_ACE, ACL,
            Authorization::{
                ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
                GetSecurityInfo, SDDL_REVISION_1, SE_FILE_OBJECT,
            },
            DACL_SECURITY_INFORMATION, GetAce, GetTokenInformation, LookupAccountSidW,
            OWNER_SECURITY_INFORMATION, PSID, SECURITY_ATTRIBUTES, TOKEN_QUERY, TOKEN_USER,
            TokenUser,
        },
        Storage::FileSystem::{
            CREATE_NEW, CreateDirectoryW, CreateFileW, FILE_BASIC_INFO, FILE_FLAG_BACKUP_SEMANTICS,
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_ID_INFO, FILE_INFO_BY_HANDLE_CLASS, FILE_READ_DATA,
            FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE, FileBasicInfo, FileIdInfo,
            GetFileInformationByHandleEx, GetVolumeInformationByHandleW, OPEN_ALWAYS, READ_CONTROL,
        },
        System::{
            SystemServices::{
                ACCESS_ALLOWED_ACE_TYPE, ACCESS_DENIED_ACE_TYPE, FILE_PERSISTENT_ACLS,
            },
            Threading::{GetCurrentProcess, OpenProcessToken},
        },
    },
    core::PWSTR,
};

/// Accounts that can already take ownership of any file, like root on Unix,
/// and the alias for the owner, which is checked on its own.
const SYSTEM: &str = "S-1-5-18";
const ADMINISTRATORS: &str = "S-1-5-32-544";
const OWNER_RIGHTS: &str = "S-1-3-4";
/// The groups that have every account of the computer or of its domain.
const EVERYONE: [&str; 8] = [
    "S-1-1-0",      // Everyone
    "S-1-2-0",      // Local
    "S-1-5-2",      // Network
    "S-1-5-4",      // Interactive
    "S-1-5-7",      // Anonymous
    "S-1-5-11",     // Authenticated Users
    "S-1-5-32-545", // Users
    "S-1-5-32-546", // Guests
];
fn is_everyone(sid: &str) -> bool {
    // The users of a domain, or each local account of a computer.
    EVERYONE.contains(&sid) || (sid.starts_with("S-1-5-21-") && sid.ends_with("-513"))
}

/// A buffer that Windows allocated for the caller.
struct Local(*mut core::ffi::c_void);
impl Drop for Local {
    fn drop(&mut self) {
        // SAFETY: every constructor stores a LocalAlloc result it owns.
        unsafe { LocalFree(self.0) };
    }
}

fn check(ok: i32) -> Result<()> {
    if ok == 0 {
        Err(Error::last_os_error())
    } else {
        Ok(())
    }
}

/// # Safety
/// `sid` must point to a valid security identifier.
unsafe fn text(sid: PSID) -> Result<String> {
    let mut raw: PWSTR = null_mut();
    // SAFETY: the caller supplies a valid SID. The result ends with a null.
    unsafe {
        check(ConvertSidToStringSidW(sid, &mut raw))?;
        let owned = Local(raw.cast());
        let mut size = 0;
        while *raw.add(size) != 0 {
            size += 1;
        }
        let value = String::from_utf16_lossy(std::slice::from_raw_parts(raw, size));
        drop(owned);
        Ok(value)
    }
}

/// Call `with` with the identifier of the account that runs this process.
fn with_user<T>(with: impl FnOnce(PSID) -> Result<T>) -> Result<T> {
    // SAFETY: the buffer is aligned for TOKEN_USER and Windows reports how
    // much of it is needed. The SID points into that buffer.
    unsafe {
        let mut token = null_mut();
        check(OpenProcessToken(
            GetCurrentProcess(),
            TOKEN_QUERY,
            &mut token,
        ))?;
        let token = OwnedHandle::from_raw_handle(token);
        let mut size = 0;
        GetTokenInformation(token.as_raw_handle(), TokenUser, null_mut(), 0, &mut size);
        let mut buffer = vec![0u64; (size as usize).div_ceil(8)];
        check(GetTokenInformation(
            token.as_raw_handle(),
            TokenUser,
            buffer.as_mut_ptr().cast(),
            size,
            &mut size,
        ))?;
        with((*buffer.as_ptr().cast::<TOKEN_USER>()).User.Sid)
    }
}
fn current_user() -> Result<String> {
    // SAFETY: the identifier is valid during the call.
    with_user(|sid| unsafe { text(sid) })
}
/// The account that runs this process, in a form that `icacls` reads.
fn user_name() -> Result<String> {
    with_user(|sid| {
        let mut name = [0u16; 256];
        let mut domain = [0u16; 256];
        let (mut name_size, mut domain_size, mut kind) = (256, 256, 0);
        // SAFETY: the sizes are the ones of the buffers. After the call they
        // are the lengths of the texts.
        let found = unsafe {
            LookupAccountSidW(
                null_mut(),
                sid,
                name.as_mut_ptr(),
                &mut name_size,
                domain.as_mut_ptr(),
                &mut domain_size,
                &mut kind,
            )
        };
        // The size of a text that does not fit is more than the buffer has.
        let read = |buffer: &[u16], size: u32| {
            String::from_utf16_lossy(buffer.get(..size as usize).unwrap_or_default())
        };
        let (name, domain) = (read(&name, name_size), read(&domain, domain_size));
        // PowerShell reads a `$`, which ends the name of some accounts of
        // services, as the start of a variable.
        if found == 0 || name.contains('$') {
            // SAFETY: the identifier is valid during the call.
            return Ok(format!("*{}", unsafe { text(sid) }?));
        }
        Ok(match domain.is_empty() {
            true => name,
            false => format!("{domain}\\{name}"),
        })
    })
}

fn wide(text: &std::ffi::OsStr) -> Vec<u16> {
    text.encode_wide().chain([0]).collect()
}
/// The standard library also gives Windows a long path in this form.
fn wide_path(path: &Path) -> Result<Vec<u16>> {
    /// A folder needs room for a short file name.
    const LONGEST: usize = 240;
    let full = std::path::absolute(path)?;
    let text = full.as_os_str();
    if text.encode_wide().count() < LONGEST {
        return Ok(wide(text));
    }
    let shown = text.to_string_lossy();
    if shown.starts_with(r"\\?\") || shown.starts_with(r"\\.\") {
        return Ok(wide(text));
    }
    let (prefix, skipped) = match shown.starts_with(r"\\") {
        true => (r"\\?\UNC\", 2),
        false => (r"\\?\", 0),
    };
    let rest = text.encode_wide().skip(skipped);
    Ok(prefix.encode_utf16().chain(rest).chain([0]).collect())
}

/// Create something that belongs to the current account, and that only this
/// account, `SYSTEM` and `Administrators` can open. `inherit` has the flags
/// that give the content of a folder the same list.
fn restricted<T>(
    inherit: &str,
    create: impl FnOnce(&SECURITY_ATTRIBUTES) -> Result<T>,
) -> Result<T> {
    let user = current_user()?;
    let entry = |sid: &str| format!("(A;{inherit};FA;;;{sid})");
    let entries = [&*user, SYSTEM, ADMINISTRATORS].map(entry).concat();
    // Protected, so that the folder above cannot add inherited entries.
    let rule = wide(format!("O:{user}D:P{entries}").as_ref());
    let mut descriptor = null_mut();
    // SAFETY: the text ends with a null, and the descriptor outlives the call
    // that reads it.
    unsafe {
        check(ConvertStringSecurityDescriptorToSecurityDescriptorW(
            rule.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        ))?;
    }
    let descriptor = Local(descriptor);
    create(&SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: descriptor.0,
        bInheritHandle: 0,
    })
}

/// Whether a network drive did not accept the access list, and can still
/// create the file with rules of its own. `new` is false for a name that can
/// be in use, because Windows also denies access to a file that goes away.
fn refuses_lists(error: &Error, new: bool) -> bool {
    match error.raw_os_error().map(|code| code as u32) {
        Some(ERROR_ACCESS_DENIED) => new,
        Some(code) => [
            ERROR_INVALID_FUNCTION,
            ERROR_NOT_SUPPORTED,
            ERROR_INVALID_PARAMETER,
            ERROR_INVALID_OWNER,
            ERROR_INVALID_ACL,
            ERROR_INVALID_SECURITY_DESCR,
        ]
        .contains(&code),
        None => false,
    }
}

/// Create one private folder in a folder that exists.
pub fn create_folder(path: &Path) -> Result<()> {
    let name = wide_path(path)?;
    // SAFETY: the name ends with a null, and the attributes are valid.
    let created = restricted("OICI", |attributes| {
        check(unsafe { CreateDirectoryW(name.as_ptr(), attributes) })
    });
    match created {
        Err(error) if refuses_lists(&error, true) => {
            std::fs::create_dir(path)?;
            warn_unlimited(path);
        }
        created => {
            created?;
            if !stores_lists(&open_folder(path)?) {
                warn_unlimited(path);
            }
        }
    }
    Ok(())
}

/// Open a file for reading and writing without following a link. A new file is
/// private from its first moment. The access list of an existing file does not
/// change.
pub fn open(path: &Path, fresh: bool) -> Result<File> {
    let name = wide_path(path)?;
    let opened = restricted("", |attributes| {
        // SAFETY: the name ends with a null, and the attributes are valid. The
        // new handle has no other owner.
        unsafe {
            let handle = CreateFileW(
                name.as_ptr(),
                GENERIC_READ | GENERIC_WRITE,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                attributes,
                if fresh { CREATE_NEW } else { OPEN_ALWAYS },
                FILE_FLAG_OPEN_REPARSE_POINT,
                null_mut(),
            );
            if handle == INVALID_HANDLE_VALUE {
                return Err(Error::last_os_error());
            }
            Ok(File::from_raw_handle(handle))
        }
    });
    match opened {
        Err(error) if refuses_lists(&error, fresh) => {
            let file = File::options()
                .read(true)
                .write(true)
                .create(!fresh)
                .create_new(fresh)
                .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
                .open(path)?;
            warn_unlimited(path);
            Ok(file)
        }
        opened => {
            let file = opened?;
            if !stores_lists(&file) {
                warn_unlimited(path);
            }
            Ok(file)
        }
    }
}

/// Whether the file system stores access lists. FAT and some network drives
/// do not. True if it does not say.
pub fn stores_lists(file: &File) -> bool {
    let mut flags = FILE_PERSISTENT_ACLS;
    // SAFETY: the handle is open, and only the flags are asked for.
    unsafe {
        GetVolumeInformationByHandleW(
            file.as_raw_handle(),
            null_mut(),
            0,
            null_mut(),
            null_mut(),
            &mut flags,
            null_mut(),
            0,
        );
    }
    flags & FILE_PERSISTENT_ACLS != 0
}

/// Ask for one kind of information about a file.
///
/// # Safety
/// `T` must be the structure that Windows writes for `kind`.
unsafe fn information<T: Default>(file: &File, kind: FILE_INFO_BY_HANDLE_CLASS) -> Result<T> {
    let mut value = T::default();
    // SAFETY: the handle is open, and the buffer is a whole `T`.
    unsafe {
        check(GetFileInformationByHandleEx(
            file.as_raw_handle(),
            kind,
            (&raw mut value).cast(),
            size_of::<T>() as u32,
        ))?;
    }
    Ok(value)
}
/// What tells one state of a file from another, and the second of its last
/// change. None if the file system does not say it: FAT can give a new file the
/// number of an old one, and it has no time for a change.
pub fn version(file: &File) -> Option<([u64; 7], i64)> {
    // From 1601 to 1970, in the units of Windows.
    const EPOCH: i64 = 116_444_736_000_000_000;
    const SECOND: i64 = 10_000_000;
    if !stores_lists(file) {
        return None;
    }
    // SAFETY: these are the structures of the two kinds.
    let (id, basic) = unsafe {
        (
            information::<FILE_ID_INFO>(file, FileIdInfo).ok()?,
            information::<FILE_BASIC_INFO>(file, FileBasicInfo).ok()?,
        )
    };
    if basic.ChangeTime <= 0 {
        return None;
    }
    let number = u128::from_le_bytes(id.FileId.Identifier);
    let version = [
        id.VolumeSerialNumber,
        number as u64,
        (number >> 64) as u64,
        file.metadata().ok()?.len(),
        basic.CreationTime as u64,
        basic.LastWriteTime as u64,
        basic.ChangeTime as u64,
    ];
    Some((version, (basic.ChangeTime - EPOCH) / SECOND))
}

/// Who can read a folder and what is in it.
pub enum Readers {
    Chosen,
    /// These groups, which have every account.
    Everyone(Vec<String>),
    /// The file system has no access lists.
    Unlimited,
}
fn open_folder(path: &Path) -> Result<File> {
    File::options()
        .access_mode(READ_CONTROL)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(path)
}
pub fn readers(folder: &Path) -> Result<Readers> {
    let folder = open_folder(folder)?;
    if !stores_lists(&folder) {
        return Ok(Readers::Unlimited);
    }
    let mut groups = vec![];
    // An entry that only new files get counts too.
    let listed = entries(&folder, |entry| {
        if let Entry::Allowed { sid, mask } = entry
            && mask & (FILE_READ_DATA | GENERIC_READ | GENERIC_ALL) != 0
            && is_everyone(&sid)
            && !groups.contains(&sid)
        {
            groups.push(sid);
        }
        true
    })?;
    Ok(match (listed, groups.is_empty()) {
        (None, _) => Readers::Everyone(vec![]),
        (_, true) => Readers::Chosen,
        _ => Readers::Everyone(groups),
    })
}
/// The command that takes a folder away from these groups. The files in it
/// follow, except those with a list of their own.
pub fn command(folder: &Path, groups: &[String]) -> Result<String> {
    // A backslash before the last quote would escape it.
    let folder: std::path::PathBuf = std::path::absolute(folder)?.components().collect();
    let accounts = [
        user_name()?,
        format!("*{SYSTEM}"),
        format!("*{ADMINISTRATORS}"),
    ];
    let mut command = format!(r#"icacls "{}" /inheritance:r"#, folder.display());
    if !groups.is_empty() {
        command += " /remove:g";
        for group in groups {
            command += &format!(r#" "*{group}""#);
        }
    }
    command += " /grant:r";
    for account in accounts {
        command += &format!(r#" "{account}:(OI)(CI)F""#);
    }
    Ok(command)
}

enum Entry {
    Allowed { sid: String, mask: u32 },
    Denied,
    Other,
}
/// Show each entry of the access list to `each` until it returns false. The
/// result has the owner and whether each call returned true. It is None for a
/// file without a list, which admits everyone.
fn entries(file: &File, mut each: impl FnMut(Entry) -> bool) -> Result<Option<(String, bool)>> {
    let mut owner = null_mut();
    let mut list: *mut ACL = null_mut();
    let mut descriptor = null_mut();
    // SAFETY: owner, list and every entry point into the descriptor, which
    // lives until the end of the block.
    unsafe {
        let code = GetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &mut owner,
            null_mut(),
            &mut list,
            null_mut(),
            &mut descriptor,
        );
        if code != 0 {
            return Err(Error::from_raw_os_error(code as i32));
        }
        let _descriptor = Local(descriptor);
        if owner.is_null() || list.is_null() {
            return Ok(None);
        }
        let owner = text(owner)?;
        for index in 0..(*list).AceCount {
            let mut entry = null_mut();
            check(GetAce(list, index.into(), &mut entry))?;
            let entry = entry.cast::<ACCESS_ALLOWED_ACE>();
            let entry = match u32::from((*entry).Header.AceType) {
                ACCESS_DENIED_ACE_TYPE => Entry::Denied,
                ACCESS_ALLOWED_ACE_TYPE => Entry::Allowed {
                    sid: text((&raw const (*entry).SidStart).cast_mut().cast())?,
                    mask: (*entry).Mask,
                },
                _ => Entry::Other,
            };
            if !each(entry) {
                return Ok(Some((owner, false)));
            }
        }
        Ok(Some((owner, true)))
    }
}

/// Whether the current user or an administrator owns the file and its access
/// list allows nobody else.
pub fn private(file: &File) -> Result<bool> {
    let user = current_user()?;
    let trusted = |sid: &str| [&*user, SYSTEM, ADMINISTRATORS, OWNER_RIGHTS].contains(&sid);
    let listed = entries(file, |entry| match entry {
        Entry::Allowed { sid, .. } => trusted(&sid),
        Entry::Denied => true,
        Entry::Other => false,
    })?;
    Ok(listed.is_some_and(|(owner, all)| all && trusted(&owner)))
}
