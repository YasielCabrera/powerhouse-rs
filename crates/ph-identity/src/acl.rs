//! Windows access lists for private files. They take the place of mode 0600.
use std::{
    fs::File,
    io::{Error, Result},
    os::windows::{
        ffi::OsStrExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle},
    },
    path::Path,
    ptr::null_mut,
};
use windows_sys::{
    Win32::{
        Foundation::{GENERIC_READ, GENERIC_WRITE, INVALID_HANDLE_VALUE, LocalFree},
        Security::{
            ACCESS_ALLOWED_ACE,
            Authorization::{
                ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
                GetSecurityInfo, SDDL_REVISION_1, SE_FILE_OBJECT,
            },
            DACL_SECURITY_INFORMATION, GetAce, GetTokenInformation, OWNER_SECURITY_INFORMATION,
            PSID, SECURITY_ATTRIBUTES, TOKEN_QUERY, TOKEN_USER, TokenUser,
        },
        Storage::FileSystem::{
            CREATE_NEW, CreateFileW, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_DELETE,
            FILE_SHARE_READ, FILE_SHARE_WRITE, OPEN_ALWAYS,
        },
        System::{
            SystemServices::{ACCESS_ALLOWED_ACE_TYPE, ACCESS_DENIED_ACE_TYPE},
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

fn current_user() -> Result<String> {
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
        text((*buffer.as_ptr().cast::<TOKEN_USER>()).User.Sid)
    }
}

/// Open a file for reading and writing without following a link. A new file
/// belongs to the current user and admits nobody else from its first moment.
/// The access list of an existing file does not change.
pub fn open(path: &Path, fresh: bool) -> Result<File> {
    let user = current_user()?;
    let wide = |text: &std::ffi::OsStr| text.encode_wide().chain([0]).collect::<Vec<_>>();
    // Protected, so that the directory cannot add inherited entries.
    let rule = wide(format!("O:{user}D:P(A;;FA;;;{user})").as_ref());
    let path = wide(path.as_os_str());
    let mut descriptor = null_mut();
    // SAFETY: both strings end with a null, and the descriptor outlives the
    // call that reads it.
    unsafe {
        check(ConvertStringSecurityDescriptorToSecurityDescriptorW(
            rule.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            null_mut(),
        ))?;
        let descriptor = Local(descriptor);
        let attributes = SECURITY_ATTRIBUTES {
            nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
            lpSecurityDescriptor: descriptor.0,
            bInheritHandle: 0,
        };
        let handle = CreateFileW(
            path.as_ptr(),
            GENERIC_READ | GENERIC_WRITE,
            FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            &attributes,
            if fresh { CREATE_NEW } else { OPEN_ALWAYS },
            FILE_FLAG_OPEN_REPARSE_POINT,
            null_mut(),
        );
        if handle == INVALID_HANDLE_VALUE {
            return Err(Error::last_os_error());
        }
        Ok(File::from_raw_handle(handle))
    }
}

/// Whether the current user or an administrator owns the file and its access
/// list allows nobody else.
pub fn private(file: &File) -> Result<bool> {
    let trusted = [
        current_user()?,
        SYSTEM.into(),
        ADMINISTRATORS.into(),
        OWNER_RIGHTS.into(),
    ];
    let mut owner = null_mut();
    let mut list = null_mut();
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
        // A file without an access list admits everyone.
        if owner.is_null() || list.is_null() || !trusted.contains(&text(owner)?) {
            return Ok(false);
        }
        for index in 0..(*list).AceCount {
            let mut entry = null_mut();
            check(GetAce(list, index.into(), &mut entry))?;
            let entry = entry.cast::<ACCESS_ALLOWED_ACE>();
            match u32::from((*entry).Header.AceType) {
                ACCESS_DENIED_ACE_TYPE => {}
                ACCESS_ALLOWED_ACE_TYPE => {
                    let sid = (&raw const (*entry).SidStart).cast_mut().cast();
                    if !trusted.contains(&text(sid)?) {
                        return Ok(false);
                    }
                }
                _ => return Ok(false),
            }
        }
    }
    Ok(true)
}
