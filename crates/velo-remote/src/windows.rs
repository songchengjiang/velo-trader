// SPDX-License-Identifier: LicenseRef-Velo-Proprietary
//! Lock down the open file before any credential is written.
use std::{
    ffi::c_void,
    fs::File,
    io,
    os::windows::io::AsRawHandle,
    ptr::{null, null_mut},
};
use velo_command::ipc::{app_container_sid, current_sid};
use windows_sys::Win32::{
    Foundation::LocalFree,
    Security::{
        Authorization::{
            ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1, SE_FILE_OBJECT,
            SetSecurityInfo,
        },
        DACL_SECURITY_INFORMATION, GetSecurityDescriptorDacl, PROTECTED_DACL_SECURITY_INFORMATION,
    },
};

struct Descriptor(*mut c_void);
impl Drop for Descriptor {
    fn drop(&mut self) {
        // SAFETY: the API returned an owned security descriptor allocated with LocalAlloc.
        unsafe {
            LocalFree(self.0);
        }
    }
}
pub(crate) fn protect(file: &File) -> io::Result<()> {
    let mut acl = format!("D:P(A;;GA;;;{})", current_sid()?);
    if let Some(sid) = app_container_sid()? {
        acl.push_str(&format!("(A;;GA;;;{sid})"));
    }
    let wide = acl.encode_utf16().chain([0]).collect::<Vec<_>>();
    let mut raw = null_mut();
    // SAFETY: wide is NUL terminated. The output descriptor outlives its DACL below.
    if unsafe {
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            wide.as_ptr(),
            SDDL_REVISION_1,
            &mut raw,
            null_mut(),
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    let descriptor = Descriptor(raw);
    let (mut present, mut dacl, mut defaulted) = (0, null_mut(), 0);
    // SAFETY: the descriptor owns the returned ACL. All outputs are writable.
    if unsafe { GetSecurityDescriptorDacl(descriptor.0, &mut present, &mut dacl, &mut defaulted) }
        == 0
        || present == 0
        || dacl.is_null()
    {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the file was opened with WRITE_DAC. No owner, group or SACL change.
    let rc = unsafe {
        SetSecurityInfo(
            file.as_raw_handle(),
            SE_FILE_OBJECT,
            DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
            null_mut(),
            null_mut(),
            dacl,
            null(),
        )
    };
    if rc != 0 {
        return Err(io::Error::from_raw_os_error(rc as i32));
    }
    Ok(())
}

#[cfg(test)]
pub(crate) fn assert_private(file: &File) {
    use windows_sys::Win32::Security::{
        ACCESS_ALLOWED_ACE,
        Authorization::{ConvertSidToStringSidW, GetSecurityInfo},
        GetAce, GetSecurityDescriptorControl, SE_DACL_PROTECTED,
    };
    let (mut dacl, mut raw) = (null_mut(), null_mut());
    // SAFETY: GetSecurityInfo returns a descriptor owning dacl and its ACEs for this scope.
    unsafe {
        assert_eq!(
            GetSecurityInfo(
                file.as_raw_handle(),
                SE_FILE_OBJECT,
                DACL_SECURITY_INFORMATION,
                null_mut(),
                null_mut(),
                &mut dacl,
                null_mut(),
                &mut raw
            ),
            0
        );
        let descriptor = Descriptor(raw);
        let (mut control, mut revision) = (0, 0);
        assert_ne!(
            GetSecurityDescriptorControl(descriptor.0, &mut control, &mut revision),
            0
        );
        assert_ne!(control & SE_DACL_PROTECTED, 0);
        assert!(!dacl.is_null());
        let mut expected = vec![current_sid().unwrap()];
        expected.extend(app_container_sid().unwrap());
        assert_eq!((*dacl).AceCount as usize, expected.len());
        for i in 0..(*dacl).AceCount {
            let mut ptr = null_mut();
            assert_ne!(GetAce(dacl, i.into(), &mut ptr), 0);
            let ace = ptr.cast::<ACCESS_ALLOWED_ACE>();
            assert_eq!((*ace).Header.AceType, 0); // ACCESS_ALLOWED_ACE_TYPE
            assert_eq!((*ace).Header.AceFlags, 0);
            let mut sid = null_mut();
            assert_ne!(
                ConvertSidToStringSidW(std::ptr::addr_of_mut!((*ace).SidStart).cast(), &mut sid),
                0
            );
            let _sid = Descriptor(sid.cast());
            let mut len = 0;
            while *sid.add(len) != 0 {
                len += 1
            }
            let text = String::from_utf16(std::slice::from_raw_parts(sid, len)).unwrap();
            expected.remove(expected.iter().position(|s| s == &text).unwrap());
        }
        assert!(expected.is_empty());
    }
}
