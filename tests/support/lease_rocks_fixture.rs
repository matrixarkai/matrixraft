// SPDX-License-Identifier: Apache-2.0
// Copyright 2026 MatrixArkAI
use std::{
    ffi::{c_char, c_int, c_void, CStr, CString},
    os::unix::ffi::OsStrExt,
    path::Path,
    ptr, slice,
};

const KEY: &[u8] = b"lease-check";
const RTLD_NOW: c_int = 2;

type Handle = *mut c_void;
type ErrorOut = *mut *mut c_char;
type Create = unsafe extern "C" fn() -> Handle;
type Destroy = unsafe extern "C" fn(Handle);
type Open = unsafe extern "C" fn(Handle, *const c_char, ErrorOut) -> Handle;
type Put = unsafe extern "C" fn(Handle, Handle, *const u8, usize, *const u8, usize, ErrorOut);
type Get = unsafe extern "C" fn(Handle, Handle, *const u8, usize, *mut usize, ErrorOut) -> *mut u8;

#[link(name = "dl")]
unsafe extern "C" {
    fn dlopen(name: *const c_char, flags: c_int) -> Handle;
    fn dlsym(handle: Handle, name: *const c_char) -> Handle;
    fn dlclose(handle: Handle) -> c_int;
}

pub struct RocksFixture {
    library: Handle,
    db: Handle,
    read_options: Handle,
    get: Get,
    free: Destroy,
    close: Destroy,
    destroy_read_options: Destroy,
}

impl RocksFixture {
    pub fn seed(library: &Path, path: &Path, value: &[u8]) -> Self {
        let library = CString::new(library.as_os_str().as_bytes()).unwrap();
        let library = unsafe { dlopen(library.as_ptr(), RTLD_NOW) };
        assert!(
            !library.is_null(),
            "could not load the selected RocksDB library"
        );
        macro_rules! symbol {
            ($name:expr, $signature:ty) => {{
                let address = unsafe { dlsym(library, $name.as_ptr()) };
                assert!(!address.is_null(), "missing RocksDB symbol {:?}", $name);
                // The selected library must export the RocksDB C API.
                unsafe { std::mem::transmute::<Handle, $signature>(address) }
            }};
        }
        let create_options = symbol!(c"rocksdb_options_create", Create);
        let destroy_options = symbol!(c"rocksdb_options_destroy", Destroy);
        let create_if_missing = symbol!(
            c"rocksdb_options_set_create_if_missing",
            unsafe extern "C" fn(Handle, u8)
        );
        let create_write_options = symbol!(c"rocksdb_writeoptions_create", Create);
        let destroy_write_options = symbol!(c"rocksdb_writeoptions_destroy", Destroy);
        let create_read_options = symbol!(c"rocksdb_readoptions_create", Create);
        let destroy_read_options = symbol!(c"rocksdb_readoptions_destroy", Destroy);
        let open = symbol!(c"rocksdb_open", Open);
        let close = symbol!(c"rocksdb_close", Destroy);
        let get = symbol!(c"rocksdb_get", Get);
        let put = symbol!(c"rocksdb_put", Put);
        let free = symbol!(c"rocksdb_free", Destroy);
        let path = CString::new(path.as_os_str().as_bytes()).unwrap();
        let mut error = ptr::null_mut();
        let (db, read_options) = unsafe {
            let options = create_options();
            assert!(!options.is_null());
            create_if_missing(options, 1);
            let db = open(options, path.as_ptr(), &mut error);
            destroy_options(options);
            check_error(error, free);
            assert!(!db.is_null());
            let write_options = create_write_options();
            assert!(!write_options.is_null());
            put(
                db,
                write_options,
                KEY.as_ptr(),
                KEY.len(),
                value.as_ptr(),
                value.len(),
                &mut error,
            );
            destroy_write_options(write_options);
            check_error(error, free);
            let read_options = create_read_options();
            assert!(!read_options.is_null());
            (db, read_options)
        };
        Self {
            library,
            db,
            read_options,
            get,
            free,
            close,
            destroy_read_options,
        }
    }

    pub fn read<'a>(&self, output: &'a mut [u8]) -> &'a [u8] {
        let mut len = 0;
        let mut error = ptr::null_mut();
        unsafe {
            let value = (self.get)(
                self.db,
                self.read_options,
                KEY.as_ptr(),
                KEY.len(),
                &mut len,
                &mut error,
            );
            check_error(error, self.free);
            assert!(!value.is_null(), "the seeded RocksDB key is missing");
            output[..len].copy_from_slice(slice::from_raw_parts(value, len));
            (self.free)(value.cast());
        }
        &output[..len]
    }
}

impl Drop for RocksFixture {
    fn drop(&mut self) {
        unsafe {
            (self.destroy_read_options)(self.read_options);
            (self.close)(self.db);
            dlclose(self.library);
        }
    }
}

unsafe fn check_error(error: *mut c_char, free: Destroy) {
    if !error.is_null() {
        // RocksDB supplies a terminated error string allocated by its C API.
        let description = unsafe { CStr::from_ptr(error) }
            .to_string_lossy()
            .into_owned();
        unsafe { free(error.cast()) };
        panic!("RocksDB lease fixture: {description}");
    }
}
