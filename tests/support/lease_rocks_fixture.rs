use std::{
    ffi::{c_char, c_int, c_void, CStr, CString},
    os::unix::ffi::OsStrExt,
    path::Path,
};

#[link(name = "dl")]
unsafe extern "C" {
    fn dlopen(name: *const c_char, flags: c_int) -> *mut c_void;
    fn dlsym(handle: *mut c_void, name: *const c_char) -> *mut c_void;
}

pub struct RocksFixture {
    seed: unsafe extern "C" fn(*const c_char, *const u8, usize),
    read: unsafe extern "C" fn(*mut u8, usize) -> usize,
}

impl RocksFixture {
    pub fn load(path: &Path) -> Self {
        let path = CString::new(path.as_os_str().as_bytes()).unwrap();
        let handle = unsafe { dlopen(path.as_ptr(), 2) };
        assert!(
            !handle.is_null(),
            "could not load the RocksDB lease fixture"
        );
        let find = |name: &CStr| {
            let symbol = unsafe { dlsym(handle, name.as_ptr()) };
            assert!(!symbol.is_null(), "missing RocksDB fixture symbol {name:?}");
            symbol
        };
        // The fixture exports these exact C signatures and stays loaded until exit.
        Self {
            seed: unsafe { std::mem::transmute(find(c"matrixraft_lease_store_seed")) },
            read: unsafe { std::mem::transmute(find(c"matrixraft_lease_store_read")) },
        }
    }

    pub fn seed(&self, path: &Path, value: &[u8]) {
        let path = CString::new(path.as_os_str().as_bytes()).unwrap();
        unsafe { (self.seed)(path.as_ptr(), value.as_ptr(), value.len()) }
    }

    pub fn read<'a>(&self, output: &'a mut [u8]) -> &'a [u8] {
        let len = unsafe { (self.read)(output.as_mut_ptr(), output.len()) };
        &output[..len]
    }
}
