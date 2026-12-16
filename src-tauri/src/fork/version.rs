use crate::core::updater::is_build_to_stable;

/// `+N` with a plain integer is a fork revision of that release: `2.6.0+1` is
/// newer than `2.6.0`, and a larger `N` is newer still. Missing metadata is
/// revision 0. Other metadata (`+autobuild.2406101530`) is not a revision.
///
/// Both sides must share the same core. Callers that already know the semver
/// cores are equal, such as the updater comparator, can rely on that too.
fn numeric_revision(version: &str) -> Option<(&str, u64)> {
    let version = version.trim().trim_start_matches('v');
    if version.is_empty() {
        return None;
    }
    match version.split_once('+') {
        None => Some((version, 0)),
        Some((core, build))
            if !core.is_empty() && !build.is_empty() && build.bytes().all(|byte| byte.is_ascii_digit()) =>
        {
            Some((core, build.parse().ok()?))
        }
        _ => None,
    }
}

/// Whether `remote` should replace `current` when semver ignores build metadata.
///
/// Numeric revisions compare only when the core text matches. Any other build
/// metadata stays older than the stable version of the same core, so an
/// autobuild still updates to the release.
pub fn same_core_remote_is_newer(current: &str, remote: &str) -> bool {
    match (numeric_revision(current), numeric_revision(remote)) {
        (Some((local_core, local_rev)), Some((remote_core, remote_rev))) => {
            local_core == remote_core && remote_rev > local_rev
        }
        _ => is_build_to_stable(current, remote),
    }
}

#[cfg(test)]
mod tests {
    use super::same_core_remote_is_newer;

    #[test]
    fn numeric_revision_beats_the_same_release() {
        assert!(same_core_remote_is_newer("2.6.0", "2.6.0+1"));
        assert!(same_core_remote_is_newer("v2.6.0", "2.6.0+1"));
        assert!(!same_core_remote_is_newer("2.6.0+1", "2.6.0"));
        assert!(same_core_remote_is_newer("2.6.0+1", "2.6.0+2"));
        assert!(!same_core_remote_is_newer("2.6.0+2", "2.6.0+1"));
        assert!(!same_core_remote_is_newer("2.6.0+1", "2.6.1"));
        assert!(!same_core_remote_is_newer("2.6.1", "2.6.0+9"));
    }

    #[test]
    fn autobuild_still_updates_to_the_stable_release() {
        assert!(same_core_remote_is_newer("2.6.0+autobuild.2406101530", "2.6.0"));
        assert!(!same_core_remote_is_newer("2.6.0+1", "2.6.0+autobuild.2406101530"));
    }
}
