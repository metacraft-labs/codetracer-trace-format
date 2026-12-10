//! A file object is named by its digest: exactly 32 lower-case hex digits,
//! stored at `cas/files/<first 2 digits>/<32 digits>`. An object id names a
//! digest only when it ends in that path, under `cas/files`; and a
//! direct-storage key is that path below the recording's own slice prefix,
//! for a tenant id and a recording id that are one path component each.
//!
//! Plain calls of the public naming functions. No mocks.

use codetracer_ctfs::trace_storage::{direct_storage_file_object_key, file_object_digest, file_object_relative_path, is_file_object_digest};

const D: &str = "0123456789abcdef0123456789abcdef";

#[test]
fn a_digest_is_exactly_32_lower_case_hex_digits() {
    assert!(is_file_object_digest(D));
    assert_eq!(file_object_relative_path(D).unwrap(), format!("cas/files/01/{D}"));
    for bad in [
        D[..31].to_string(),
        format!("{D}0"),
        format!("{D}{D}"),
        D.to_uppercase(),
        format!("{}g", &D[..31]),
        String::new(),
    ] {
        assert!(!is_file_object_digest(&bad), "{bad:?}");
        assert!(file_object_relative_path(&bad).is_err(), "{bad:?}");
    }
}

#[test]
fn an_object_id_names_a_digest_only_under_cas_files() {
    assert_eq!(file_object_digest(&format!("cas/files/01/{D}")), Some(D.to_string()));
    assert_eq!(
        file_object_digest(&format!("traces/tenant-a/rec-1/slices/cas/files/01/{D}")),
        Some(D.to_string())
    );
    for bad in [
        format!("traces/tenant-a/rec-1/slices/cache/files/01/{D}"),
        format!("traces/tenant-a/rec-1/slices/cas/blobs/01/{D}"),
        format!("cas/files/02/{D}"),
        format!("cas/files/01/{D}0"),
        format!("cas/files/01/{}", D.to_uppercase()),
        format!("files/01/{D}"),
    ] {
        assert_eq!(file_object_digest(&bad), None, "{bad}");
    }
}

#[test]
fn a_direct_storage_key_is_the_digest_path_below_the_recordings_slices() {
    assert_eq!(
        direct_storage_file_object_key("tenant-a", "rec-1", D).unwrap(),
        format!("traces/tenant-a/rec-1/slices/cas/files/01/{D}")
    );
    for (tenant, recording) in [("", "rec-1"), ("tenant-a", ""), ("tenant/a", "rec-1"), ("tenant-a", "rec/1")] {
        assert!(direct_storage_file_object_key(tenant, recording, D).is_err(), "{tenant:?} {recording:?}");
    }
    assert!(direct_storage_file_object_key("tenant-a", "rec-1", &D.to_uppercase()).is_err());
}
