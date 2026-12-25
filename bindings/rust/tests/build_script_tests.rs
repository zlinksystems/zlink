// SPDX-License-Identifier: MPL-2.0

//! Where `build.rs` finds the Windows Core files.

#[allow(dead_code)]
#[path = "../build.rs"]
mod build_script;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

struct NativeDirectory(PathBuf);

impl NativeDirectory {
    fn with_files(test: &str, files: &[&str]) -> Self {
        static NEXT_ID: AtomicUsize = AtomicUsize::new(0);
        let root = loop {
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let candidate = std::env::temp_dir().join(format!(
                "zlink-rust-build-{}-{id}-{test}",
                std::process::id()
            ));
            match std::fs::create_dir(&candidate) {
                Ok(()) => break candidate,
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("failed to create {}: {error}", candidate.display()),
            }
        };
        let directory = Self(root);
        for file in files {
            let path = directory.0.join(file);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, b"").unwrap();
        }
        directory
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for NativeDirectory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn windows_files_are_found_in_one_directory() {
    let native = NativeDirectory::with_files("flat", &["zlink.dll", "zlink.lib"]);
    assert_eq!(
        build_script::windows_native_dirs(native.path()),
        Some((native.path().to_path_buf(), native.path().to_path_buf()))
    );
}

#[test]
fn windows_files_are_found_in_a_core_package() {
    let native = NativeDirectory::with_files("package", &["bin/zlink.dll", "lib/zlink.lib"]);
    assert_eq!(
        build_script::windows_native_dirs(native.path()),
        Some((native.path().join("bin"), native.path().join("lib")))
    );
}

#[test]
fn windows_files_missing_or_split_between_layouts_are_rejected() {
    for (test, files) in [
        ("no-library", &["bin/zlink.dll"][..]),
        ("no-runtime", &["lib/zlink.lib"][..]),
        ("split", &["zlink.dll", "lib/zlink.lib"][..]),
    ] {
        let native = NativeDirectory::with_files(test, files);
        assert_eq!(build_script::windows_native_dirs(native.path()), None);
    }
}
