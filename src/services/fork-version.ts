// `+N` is a fork revision of that release (`2.6.0+1` > `2.6.0`). Other
// build metadata stays older than the stable version, matching the backend.

const numericBuildRevision = (version: string | null): number | null => {
  if (!version) return null
  const plus = version.indexOf('+')
  if (plus === -1) return 0
  const build = version.slice(plus + 1)
  return /^\d+$/.test(build) ? Number(build) : null
}

export const sameCoreRemoteIsNewer = (
  local: string | null,
  remote: string | null,
): boolean => {
  const localRevision = numericBuildRevision(local)
  const remoteRevision = numericBuildRevision(remote)
  if (localRevision !== null && remoteRevision !== null) {
    return remoteRevision > localRevision
  }
  return (
    /^\d+\.\d+\.\d+\+[0-9A-Za-z.-]+$/.test(local ?? '') &&
    remote === local?.split('+')[0]
  )
}
