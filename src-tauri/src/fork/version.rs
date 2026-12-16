use crate::core::updater::is_build_to_stable;

/// `+N` with a plain integer is a fork revision of that release: `2.6.0+1` is
/// newer than `2.6.0`, and a larger `N` is newer still. Missing metadata is
/// revision 0. Other metadata (`+autobuild.2406101530`) is not a revision.
fn numeric_build_revision(version: &str) -> Option<u64> {
    let version = version.trim().trim_start_matches('v');
    match version.split_once('+') {
        None if !version.is_empty() => Some(0),
        Some((core, build))
            if !core.is_empty()
                && !build.is_empty()
                && build.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            build.parse().ok()
        }
        _ => None,
    }
}

/// Whether `remote` should replace `current` when semver ignores build metadata.
///
/// Numeric revisions compare against each other. Any other build metadata stays
/// older than the stable version of the same core, so an autobuild still updates
/// to the release.
pub fn same_core_remote_is_newer(current: &str, remote: &str) -> bool {
    match (numeric_build_revision(current), numeric_build_revision(remote)) {
        (Some(local_rev), Some(remote_rev)) => remote_rev > local_rev,
        _ => is_build_to_stable(current, remote),
    }
}
