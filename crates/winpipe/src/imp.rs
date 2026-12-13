//! The Windows implementation. Each `unsafe` block wraps one Win32 call and
//! says what it relies on.

use std::ffi::{OsStr, c_void};
use std::io;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::AsRawHandle;
use std::ptr;

use tokio::net::windows::named_pipe::{NamedPipeClient, NamedPipeServer, PipeMode, ServerOptions};
use windows_sys::Win32::Foundation::{
    CloseHandle, ERROR_INSUFFICIENT_BUFFER, ERROR_NONE_MAPPED, ERROR_PIPE_BUSY, HANDLE,
    INVALID_HANDLE_VALUE, LocalFree,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertSidToStringSidW, ConvertStringSecurityDescriptorToSecurityDescriptorW,
    ConvertStringSidToSidW, GetSecurityInfo, SDDL_REVISION_1, SE_KERNEL_OBJECT,
};
use windows_sys::Win32::Security::{
    GetTokenInformation, LookupAccountNameW, OWNER_SECURITY_INFORMATION, PSECURITY_DESCRIPTOR,
    PSID, RevertToSelf, SECURITY_ATTRIBUTES, SID_NAME_USE, SidTypeAlias, SidTypeGroup,
    SidTypeWellKnownGroup, TOKEN_QUERY, TOKEN_USER, TokenUser,
};
use windows_sys::Win32::Storage::FileSystem::{
    CreateFileW, FILE_FLAG_OVERLAPPED, FILE_GENERIC_READ, FILE_WRITE_DATA, OPEN_EXISTING,
    SECURITY_IDENTIFICATION, SECURITY_SQOS_PRESENT,
};
use windows_sys::Win32::System::Pipes::{
    GetNamedPipeClientProcessId, GetNamedPipeServerProcessId, ImpersonateNamedPipeClient,
};
use windows_sys::Win32::System::Threading::{
    GetCurrentProcess, GetCurrentThread, OpenProcessToken, OpenThreadToken,
};

/// What the kernel says about the process on the other end of a pipe.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PipePeer {
    /// The account SID in string form, `S-1-5-21-...`.
    pub sid: String,
    /// The process id, as `GetNamedPipeClientProcessId` /
    /// `GetNamedPipeServerProcessId` report it: an observation, never an
    /// identity.
    pub pid: u32,
}

/// What a client of a pipe opened to other accounts is granted, and what
/// `open_client` asks for: read, and write data (0x0012008B). Not
/// `FILE_GENERIC_WRITE`: on a pipe its `FILE_APPEND_DATA` is
/// `FILE_CREATE_PIPE_INSTANCE`, and a client that held it could create
/// instances of the name and receive the clients meant for the server.
/// `FILE_GENERIC_READ` carries `READ_CONTROL`, which `server_peer` needs.
const CLIENT_ACCESS: u32 = FILE_GENERIC_READ | FILE_WRITE_DATA;

/// A pipe's security descriptor: full access to this process's user and to
/// `SYSTEM`, and, where the constructor says so, the client access
/// (`CLIENT_ACCESS`) to every authenticated account or to one group.
///
/// The default descriptor of a named pipe grants "read access to Everyone
/// and the anonymous account" (`docs/research/ipc.md` §3.2), which is why
/// [0010 §4.5] requires an explicit one. The owner is named by SID rather
/// than left to the token's default owner, which for an elevated
/// administrator is the `Administrators` group rather than the account.
pub struct PipeDacl {
    sd: PSECURITY_DESCRIPTOR,
}

// SAFETY: the descriptor is written once by `ConvertStringSecurityDescriptor
// ToSecurityDescriptorW` and only read afterwards; it is freed exactly once,
// in `Drop`.
unsafe impl Send for PipeDacl {}
// SAFETY: as above — shared reads of immutable memory.
unsafe impl Sync for PipeDacl {}

impl PipeDacl {
    /// Full access for the user this process runs as and for `SYSTEM`, and
    /// nothing for anyone else: the pipe's counterpart of a `0600` socket
    /// file.
    pub fn owner_only() -> io::Result<PipeDacl> {
        PipeDacl::with_client(None)
    }

    /// [`owner_only`](Self::owner_only), plus connect, read and write for
    /// every authenticated account (`AU`), which never includes creating an
    /// instance of the name.
    pub fn authenticated_users() -> io::Result<PipeDacl> {
        PipeDacl::with_client(Some("AU"))
    }

    /// [`owner_only`](Self::owner_only), plus what
    /// [`authenticated_users`](Self::authenticated_users) grants, for the
    /// members of `group`: a group name, or a SID string `S-1-...`.
    ///
    /// A name that names nothing is [`io::ErrorKind::NotFound`], one that
    /// names an account other than a group [`io::ErrorKind::InvalidInput`].
    pub fn group(group: &str) -> io::Result<PipeDacl> {
        PipeDacl::with_client(Some(&group_sid(group)?))
    }

    /// `client` is an SDDL trustee: `AU`, or a SID string the OS wrote.
    fn with_client(client: Option<&str>) -> io::Result<PipeDacl> {
        let sid = Token::of_process()?.user_sid()?;
        // SDDL: owner is this account; a protected DACL (no inheritance)
        // with generic-all for SYSTEM and for this account, and the client
        // access for the client trustee.
        let mut sddl = format!("O:{sid}D:P(A;;GA;;;SY)(A;;GA;;;{sid})");
        if let Some(client) = client {
            sddl.push_str(&format!("(A;;0x{CLIENT_ACCESS:x};;;{client})"));
        }
        PipeDacl::from_sddl(&sddl)
    }

    fn from_sddl(sddl: &str) -> io::Result<PipeDacl> {
        let wide: Vec<u16> = sddl.encode_utf16().chain(Some(0)).collect();
        let mut sd: PSECURITY_DESCRIPTOR = ptr::null_mut();
        // SAFETY: `wide` is a NUL-terminated UTF-16 string that outlives the
        // call; `sd` is a valid out-pointer and receives a `LocalAlloc`ed
        // self-relative descriptor that `Drop` frees.
        let ok = unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                wide.as_ptr(),
                SDDL_REVISION_1,
                &mut sd,
                ptr::null_mut(),
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(PipeDacl { sd })
    }
}

impl Drop for PipeDacl {
    fn drop(&mut self) {
        // SAFETY: `sd` came from `ConvertStringSecurityDescriptorToSecurity
        // DescriptorW`, which documents `LocalFree` as its release.
        unsafe { LocalFree(self.sd) };
    }
}

impl std::fmt::Debug for PipeDacl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PipeDacl")
    }
}

/// The SID string of the group `group` names: a SID string `S-1-...`, or a
/// name `LookupAccountNameW` resolves to a group.
///
/// Always a string the OS wrote, never `group` itself: the result is spliced
/// into SDDL, where `"S-1-1-0)(A;;GA;;;WD"` would otherwise become a second
/// ACE.
fn group_sid(group: &str) -> io::Result<String> {
    let not_found = || {
        io::Error::new(
            io::ErrorKind::NotFound,
            format!("no local group named {group:?}"),
        )
    };
    // A NUL would end the name early, and the rest would name a group the
    // caller did not write.
    if group.contains('\0') {
        return Err(not_found());
    }
    let wide: Vec<u16> = group.encode_utf16().chain(Some(0)).collect();
    if group.starts_with("S-1-") {
        let mut sid: PSID = ptr::null_mut();
        // SAFETY: `wide` is a NUL-terminated UTF-16 string that outlives the
        // call; `sid` is a valid out-pointer and receives a `LocalAlloc`ed SID
        // freed below.
        if unsafe { ConvertStringSidToSidW(wide.as_ptr(), &mut sid) } == 0 {
            return Err(io::Error::last_os_error());
        }
        let text = sid_to_string(sid);
        // SAFETY: `sid` came from `ConvertStringSidToSidW`, which documents
        // `LocalFree` as its release; nothing reads it after this.
        unsafe { LocalFree(sid) };
        return text;
    }
    let lookup_error = |e: io::Error| {
        if e.raw_os_error() == Some(ERROR_NONE_MAPPED as i32) {
            not_found()
        } else {
            e
        }
    };
    let (mut sid_len, mut domain_len) = (0u32, 0u32);
    let mut use_: SID_NAME_USE = 0;
    // SAFETY: `wide` is a NUL-terminated UTF-16 string that outlives the
    // call; null buffers with zero sizes ask for the sizes, which the call
    // writes through the valid `sid_len` and `domain_len` out-pointers while
    // failing with `ERROR_INSUFFICIENT_BUFFER`.
    let sized = unsafe {
        LookupAccountNameW(
            ptr::null(),
            wide.as_ptr(),
            ptr::null_mut(),
            &mut sid_len,
            ptr::null_mut(),
            &mut domain_len,
            &mut use_,
        )
    };
    if sized == 0 {
        let sizing = io::Error::last_os_error();
        if sizing.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
            return Err(lookup_error(sizing));
        }
    }
    // `u32` storage so the buffer satisfies a SID's alignment.
    let mut sid = vec![0u32; (sid_len as usize).div_ceil(size_of::<u32>())];
    let mut domain = vec![0u16; domain_len as usize];
    // SAFETY: `sid` is at least `sid_len` bytes and `domain` `domain_len`
    // UTF-16 units of writable memory, the sizes the first call asked for;
    // the length and `use_` out-pointers are valid.
    let ok = unsafe {
        LookupAccountNameW(
            ptr::null(),
            wide.as_ptr(),
            sid.as_mut_ptr().cast::<c_void>(),
            &mut sid_len,
            domain.as_mut_ptr(),
            &mut domain_len,
            &mut use_,
        )
    };
    if ok == 0 {
        return Err(lookup_error(io::Error::last_os_error()));
    }
    if ![SidTypeGroup, SidTypeAlias, SidTypeWellKnownGroup].contains(&use_) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("{group:?} is not a group"),
        ));
    }
    sid_to_string(sid.as_mut_ptr().cast::<c_void>())
}

/// Creates one server instance of the pipe at `path` (`\\.\pipe\<name>`).
///
/// Byte mode, local clients only (`PIPE_REJECT_REMOTE_CLIENTS`), and the
/// caller's descriptor rather than the default one. `first` sets
/// `FILE_FLAG_FIRST_PIPE_INSTANCE`, which makes the call fail if the name
/// already exists — the answer to pipe squatting, where another process
/// creates the name first and receives the clients meant for this one.
pub fn create_instance(path: &OsStr, dacl: &PipeDacl, first: bool) -> io::Result<NamedPipeServer> {
    let mut attrs = SECURITY_ATTRIBUTES {
        nLength: size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: dacl.sd,
        bInheritHandle: 0,
    };
    // SAFETY: `attrs` is a fully initialised `SECURITY_ATTRIBUTES` that lives
    // for the duration of the call, and the descriptor it points to is owned
    // by `dacl`, which outlives the call; `CreateNamedPipeW` copies what it
    // keeps.
    unsafe {
        ServerOptions::new()
            .pipe_mode(PipeMode::Byte)
            .reject_remote_clients(true)
            .first_pipe_instance(first)
            .create_with_security_attributes_raw(path, ptr::from_mut(&mut attrs).cast::<c_void>())
    }
}

/// Opens the client end of the pipe at `path`.
///
/// Identification-level impersonation only: the server may learn who the
/// client is, and may not act as the client. `ERROR_PIPE_BUSY` — every
/// instance connected, none listening — is returned as is; see
/// [`is_pipe_busy`].
///
/// The client asks for `CLIENT_ACCESS` (read, and write data), not
/// `GENERIC_WRITE`, so that it can open a pipe whose descriptor grants it no
/// more. Called inside a Tokio runtime, whose reactor the handle is
/// registered with.
pub fn open_client(path: &OsStr) -> io::Result<NamedPipeClient> {
    let wide: Vec<u16> = path.encode_wide().chain(Some(0)).collect();
    // SAFETY: `wide` is a NUL-terminated UTF-16 string that outlives the
    // call; no security attributes and no template handle are passed.
    let handle = unsafe {
        CreateFileW(
            wide.as_ptr(),
            CLIENT_ACCESS,
            0,
            ptr::null(),
            OPEN_EXISTING,
            FILE_FLAG_OVERLAPPED | SECURITY_SQOS_PRESENT | SECURITY_IDENTIFICATION,
            ptr::null_mut(),
        )
    };
    if handle == INVALID_HANDLE_VALUE {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `handle` is a pipe handle `CreateFileW` just opened for
    // overlapped I/O, owned by nothing else; the client takes it over and
    // closes it, also when registering it with the reactor fails.
    unsafe { NamedPipeClient::from_raw_handle(handle) }
}

/// Whether `error` is `ERROR_PIPE_BUSY`: the pipe exists and every instance
/// is taken, so the open should be retried.
pub fn is_pipe_busy(error: &io::Error) -> bool {
    error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32)
}

/// Who connected to `server`, by the kernel's account.
///
/// Reads the client's token SID through `ImpersonateNamedPipeClient`,
/// which requires that the client has written at least one byte, and
/// reverts before returning on every path. The SID is the identity; the pid
/// is an observation.
pub fn client_peer(server: &NamedPipeServer) -> io::Result<PipePeer> {
    let handle: HANDLE = server.as_raw_handle();
    let pid = pipe_pid(handle, GetNamedPipeClientProcessId)?;
    let sid = {
        let _impersonating = Impersonation::begin(handle)?;
        Token::of_thread()?.user_sid()?
    };
    Ok(PipePeer { sid, pid })
}

/// Who created the pipe `client` connected to, by the kernel's account.
///
/// The owner SID of the pipe object, which the creating process's token
/// set; the pid is `GetNamedPipeServerProcessId`'s.
pub fn server_peer(client: &NamedPipeClient) -> io::Result<PipePeer> {
    let handle: HANDLE = client.as_raw_handle();
    let pid = pipe_pid(handle, GetNamedPipeServerProcessId)?;
    let sid = owner_sid(handle)?;
    Ok(PipePeer { sid, pid })
}

fn pipe_pid(
    handle: HANDLE,
    query: unsafe extern "system" fn(HANDLE, *mut u32) -> i32,
) -> io::Result<u32> {
    let mut pid = 0u32;
    // SAFETY: `handle` is an open pipe handle borrowed for the call, `pid` a
    // valid out-pointer.
    if unsafe { query(handle, &mut pid) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(pid)
}

fn owner_sid(handle: HANDLE) -> io::Result<String> {
    let mut owner: PSID = ptr::null_mut();
    let mut sd: PSECURITY_DESCRIPTOR = ptr::null_mut();
    // SAFETY: `handle` is an open handle borrowed for the call; the out
    // pointers are valid; `sd` receives a `LocalAlloc`ed descriptor that
    // owns the memory `owner` points into, freed below after the SID is
    // copied out.
    let err = unsafe {
        GetSecurityInfo(
            handle,
            SE_KERNEL_OBJECT,
            OWNER_SECURITY_INFORMATION,
            &mut owner,
            ptr::null_mut(),
            ptr::null_mut(),
            ptr::null_mut(),
            &mut sd,
        )
    };
    if err != 0 {
        return Err(io::Error::from_raw_os_error(err as i32));
    }
    let sid = sid_to_string(owner);
    // SAFETY: `sd` came from `GetSecurityInfo`, which documents `LocalFree`
    // as its release; nothing reads `owner` after this.
    unsafe { LocalFree(sd) };
    sid
}

/// Client impersonation on the current thread, reverted on drop.
struct Impersonation(());

impl Impersonation {
    fn begin(pipe: HANDLE) -> io::Result<Impersonation> {
        // SAFETY: `pipe` is an open server-end handle borrowed for the call.
        // The impersonation is thread-local and `Drop` reverts it before any
        // await can move this task to another thread.
        if unsafe { ImpersonateNamedPipeClient(pipe) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Impersonation(()))
    }
}

impl Drop for Impersonation {
    fn drop(&mut self) {
        // SAFETY: no preconditions.
        if unsafe { RevertToSelf() } == 0 {
            // A thread that cannot drop the client's identity must not go on
            // to run anything else as that identity. A panic would not stop
            // it: whatever runs the task catches the unwinding and the thread
            // — a runtime worker — carries on with the client's token still
            // attached. Only ending the process does.
            eprintln!(
                "RevertToSelf failed after ImpersonateNamedPipeClient: {}",
                io::Error::last_os_error()
            );
            std::process::abort();
        }
    }
}

/// An access token handle, closed on drop.
struct Token(HANDLE);

impl Token {
    /// The impersonation token of the current thread.
    fn of_thread() -> io::Result<Token> {
        let mut handle: HANDLE = ptr::null_mut();
        // SAFETY: `GetCurrentThread` is a pseudo-handle that needs no
        // closing; `handle` is a valid out-pointer. `OpenAsSelf` is set so
        // the check runs against the process's own identity rather than the
        // client's, which may not be allowed to open its own token.
        if unsafe { OpenThreadToken(GetCurrentThread(), TOKEN_QUERY, 1, &mut handle) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Token(handle))
    }

    /// The primary token of this process.
    fn of_process() -> io::Result<Token> {
        let mut handle: HANDLE = ptr::null_mut();
        // SAFETY: `GetCurrentProcess` is a pseudo-handle that needs no
        // closing; `handle` is a valid out-pointer.
        if unsafe { OpenProcessToken(GetCurrentProcess(), TOKEN_QUERY, &mut handle) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(Token(handle))
    }

    /// The token's user SID, as a string.
    fn user_sid(&self) -> io::Result<String> {
        let mut len = 0u32;
        // SAFETY: a null buffer of length zero asks for the required size;
        // the contract is that the call fails with
        // `ERROR_INSUFFICIENT_BUFFER` and sets `len`.
        unsafe { GetTokenInformation(self.0, TokenUser, ptr::null_mut(), 0, &mut len) };
        let sizing = io::Error::last_os_error();
        if sizing.raw_os_error() != Some(ERROR_INSUFFICIENT_BUFFER as i32) {
            return Err(sizing);
        }
        // `u64` storage so the buffer satisfies `TOKEN_USER`'s pointer
        // alignment.
        let mut buf = vec![0u64; (len as usize).div_ceil(size_of::<u64>())];
        // SAFETY: `buf` is at least `len` bytes of writable, 8-byte-aligned
        // memory, which is what `TOKEN_USER` requires; `len` is a valid
        // out-pointer.
        let ok = unsafe {
            GetTokenInformation(
                self.0,
                TokenUser,
                buf.as_mut_ptr().cast::<c_void>(),
                len,
                &mut len,
            )
        };
        if ok == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: the call filled `buf` with a `TOKEN_USER` whose SID pointer
        // points inside `buf`, which lives until this function returns; the
        // string is copied out before that.
        let sid: PSID = unsafe { (*buf.as_ptr().cast::<TOKEN_USER>()).User.Sid };
        sid_to_string(sid)
    }
}

impl Drop for Token {
    fn drop(&mut self) {
        // SAFETY: `self.0` is a token handle this type opened and owns.
        unsafe { CloseHandle(self.0) };
    }
}

fn sid_to_string(sid: PSID) -> io::Result<String> {
    let mut wide: *mut u16 = ptr::null_mut();
    // SAFETY: `sid` is a valid SID for the duration of the call; `wide` is a
    // valid out-pointer and receives a `LocalAlloc`ed NUL-terminated UTF-16
    // string freed below.
    if unsafe { ConvertSidToStringSidW(sid, &mut wide) } == 0 {
        return Err(io::Error::last_os_error());
    }
    let mut len = 0usize;
    // SAFETY: the string is NUL-terminated, so every index read before the
    // terminator is in bounds.
    while unsafe { *wide.add(len) } != 0 {
        len += 1;
    }
    // SAFETY: `len` code units starting at `wide` were just read as
    // non-NUL and are valid for the lifetime of the allocation.
    let text = String::from_utf16_lossy(unsafe { std::slice::from_raw_parts(wide, len) });
    // SAFETY: `wide` came from `ConvertSidToStringSidW`, which documents
    // `LocalFree` as its release.
    unsafe { LocalFree(wide.cast::<c_void>()) };
    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::windows::named_pipe::ClientOptions;
    use windows_sys::Win32::Foundation::GENERIC_ALL;
    use windows_sys::Win32::Security::{
        ACCESS_ALLOWED_ACE, ACL, ACL_SIZE_INFORMATION, AclSizeInformation,
        DACL_SECURITY_INFORMATION, GetAce, GetAclInformation,
    };
    use windows_sys::Win32::Storage::FileSystem::{FILE_ALL_ACCESS, FILE_CREATE_PIPE_INSTANCE};

    /// `ACCESS_ALLOWED_ACE_TYPE` (winnt.h).
    const ACCESS_ALLOWED_ACE_TYPE: u8 = 0;

    fn name(tag: &str) -> String {
        format!(r"\\.\pipe\weida-winpipe-{}-{tag}", std::process::id())
    }

    /// The SID of the account this process runs as.
    fn me() -> String {
        Token::of_process()
            .and_then(|token| token.user_sid())
            .expect("this process's SID")
    }

    /// Whether `mask` is what `GA` grants, as the kernel stores it: mapped to
    /// the pipe's full access, or kept generic.
    fn full(mask: u32) -> bool {
        mask == FILE_ALL_ACCESS || mask == GENERIC_ALL
    }

    /// The DACL of the pipe `handle` refers to: type, mask and SID of each
    /// entry, in order.
    fn dacl_of(handle: HANDLE) -> std::io::Result<Vec<(u8, u32, String)>> {
        let mut dacl: *mut ACL = ptr::null_mut();
        let mut sd: PSECURITY_DESCRIPTOR = ptr::null_mut();
        // SAFETY: `handle` is an open pipe handle borrowed for the call; the
        // out-pointers are valid; `sd` receives a `LocalAlloc`ed descriptor
        // that owns the memory `dacl` points into, freed below after the
        // entries are copied out.
        let err = unsafe {
            GetSecurityInfo(
                handle,
                SE_KERNEL_OBJECT,
                DACL_SECURITY_INFORMATION,
                ptr::null_mut(),
                ptr::null_mut(),
                &mut dacl,
                ptr::null_mut(),
                &mut sd,
            )
        };
        if err != 0 {
            return Err(std::io::Error::from_raw_os_error(err as i32));
        }
        let entries = aces(dacl);
        // SAFETY: `sd` came from `GetSecurityInfo`, which documents
        // `LocalFree` as its release; nothing reads `dacl` after this.
        unsafe { LocalFree(sd) };
        entries
    }

    /// The entries of `dacl`, which points into a descriptor the caller keeps
    /// alive.
    fn aces(dacl: *const ACL) -> std::io::Result<Vec<(u8, u32, String)>> {
        let mut size = ACL_SIZE_INFORMATION::default();
        // SAFETY: `dacl` is a valid ACL for the duration of the call; `size`
        // is writable memory of the length passed.
        let ok = unsafe {
            GetAclInformation(
                dacl,
                ptr::from_mut(&mut size).cast::<c_void>(),
                size_of::<ACL_SIZE_INFORMATION>() as u32,
                AclSizeInformation,
            )
        };
        if ok == 0 {
            return Err(std::io::Error::last_os_error());
        }
        (0..size.AceCount)
            .map(|index| {
                let mut ace: *mut c_void = ptr::null_mut();
                // SAFETY: `index` is below the ACL's entry count; `ace` is a
                // valid out-pointer and receives a pointer into `dacl`.
                if unsafe { GetAce(dacl, index, &mut ace) } == 0 {
                    return Err(std::io::Error::last_os_error());
                }
                let ace = ace.cast::<ACCESS_ALLOWED_ACE>();
                // SAFETY: the entries of these descriptors are access-allowed
                // ones, an `ACE_HEADER`, a mask and a SID starting at
                // `SidStart`, all inside the ACL, which outlives these reads.
                let (kind, mask, sid) = unsafe {
                    (
                        (*ace).Header.AceType,
                        (*ace).Mask,
                        ptr::addr_of!((*ace).SidStart).cast_mut().cast::<c_void>(),
                    )
                };
                Ok((kind, mask, sid_to_string(sid)?))
            })
            .collect()
    }

    /// Tests that touch the filesystem, network, processes or real time: the
    /// integration tier (`.config/nextest.toml`).
    mod io {
        use super::*;

        /// Claim: a pipe open to every authenticated account holds `SYSTEM`,
        /// the owner and `AU`, the last with the client access and without
        /// `FILE_CREATE_PIPE_INSTANCE`; a client opens it, both ends talk,
        /// and the server learns the client's account.
        #[tokio::test]
        async fn an_authenticated_users_pipe_lets_every_account_connect_and_none_create_an_instance()
         {
            let path = name("au");
            let path = OsStr::new(&path);
            let me = me();
            let dacl = PipeDacl::authenticated_users().expect("descriptor");
            let mut server = create_instance(path, &dacl, true).expect("the first instance");

            let entries = dacl_of(server.as_raw_handle()).expect("the pipe's DACL");
            assert_eq!(entries.len(), 3, "{entries:?}");
            assert!(
                entries
                    .iter()
                    .all(|(kind, _, _)| *kind == ACCESS_ALLOWED_ACE_TYPE),
                "{entries:?}"
            );
            assert!(
                entries[0].2 == "S-1-5-18" && full(entries[0].1),
                "{entries:?}"
            );
            assert!(entries[1].2 == me && full(entries[1].1), "{entries:?}");
            assert_eq!(entries[2].2, "S-1-5-11", "{entries:?}");
            assert_eq!(entries[2].1, CLIENT_ACCESS, "{entries:?}");
            assert_eq!(entries[2].1 & FILE_CREATE_PIPE_INSTANCE, 0);

            let mut client = open_client(path).expect("open");
            server.connect().await.expect("accept");
            client.write_all(b"ping").await.expect("client write");
            let mut buf = [0u8; 4];
            server.read_exact(&mut buf).await.expect("server read");
            assert_eq!(&buf, b"ping");
            server.write_all(b"pong").await.expect("server write");
            client.read_exact(&mut buf).await.expect("client read");
            assert_eq!(&buf, b"pong");
            assert_eq!(client_peer(&server).expect("the client's token").sid, me);
        }

        /// Claim: the owner-only descriptor holds `SYSTEM` and the owner and
        /// nobody else.
        #[tokio::test]
        async fn an_owner_only_pipe_admits_nobody_else() {
            let path = name("owner");
            let dacl = PipeDacl::owner_only().expect("descriptor");
            let server =
                create_instance(OsStr::new(&path), &dacl, true).expect("the first instance");
            let entries = dacl_of(server.as_raw_handle()).expect("the pipe's DACL");
            assert_eq!(entries.len(), 2, "{entries:?}");
            assert!(
                entries
                    .iter()
                    .all(|(kind, _, _)| *kind == ACCESS_ALLOWED_ACE_TYPE),
                "{entries:?}"
            );
            assert!(
                entries[0].2 == "S-1-5-18" && full(entries[0].1),
                "{entries:?}"
            );
            assert!(entries[1].2 == me() && full(entries[1].1), "{entries:?}");
        }

        /// Claim: a group, named by SID or by name, gets the client access
        /// under its own SID; a name that names nothing is `NotFound`, and a
        /// SID string with SDDL after it builds no descriptor.
        #[tokio::test]
        async fn a_group_pipe_grants_the_group_the_client_access() {
            let third = |group: &str, tag: &str| {
                let dacl = PipeDacl::group(group).expect(group);
                let server = create_instance(OsStr::new(&name(tag)), &dacl, true)
                    .expect("the first instance");
                let entries = dacl_of(server.as_raw_handle()).expect("the pipe's DACL");
                assert_eq!(entries.len(), 3, "{entries:?}");
                let (_, mask, sid) = entries[2].clone();
                (mask, sid)
            };
            assert_eq!(
                third("S-1-5-32-545", "users"),
                (CLIENT_ACCESS, "S-1-5-32-545".to_owned())
            );
            assert_eq!(third("SYSTEM", "system").1, "S-1-5-18");

            let err = PipeDacl::group("weida-no-such-group").unwrap_err();
            assert_eq!(err.kind(), ErrorKind::NotFound, "{err}");
            assert!(
                PipeDacl::group("S-1-1-0)(A;;GA;;;WD").is_err(),
                "a SID string with SDDL after it built a descriptor"
            );
        }

        /// Claim: the client access is enough to open a pipe and too little to
        /// create an instance of it. The descriptor grants this account
        /// exactly what `AU` gets, which stands in for a second account: a
        /// `GENERIC_WRITE` open is refused, `open_client` is not, and a
        /// further instance is refused.
        #[tokio::test]
        async fn the_client_access_opens_a_pipe_and_creates_no_instance() {
            let path = name("client-access");
            let path = OsStr::new(&path);
            let dacl = PipeDacl::from_sddl(&format!("D:P(A;;0x{CLIENT_ACCESS:x};;;{})", me()))
                .expect("descriptor");
            let server = create_instance(path, &dacl, true).expect("the first instance");

            let err = ClientOptions::new().open(path).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::PermissionDenied, "{err}");

            let _client = open_client(path).expect("open with the client access");
            server.connect().await.expect("accept");

            let err = create_instance(path, &dacl, false).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::PermissionDenied, "{err}");
        }
    }
}
