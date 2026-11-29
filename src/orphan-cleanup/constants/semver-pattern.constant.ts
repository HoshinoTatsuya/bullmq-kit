/** `X.Y.Z`, prerelease `-…` (group 4) and build `+…` per semver. No g flag: shared `lastIndex` state is not needed. */
export const SEMVER_PATTERN = /^(\d+)\.(\d+)\.(\d+)(?:-([0-9A-Za-z.-]+))?(?:\+[0-9A-Za-z.-]+)?$/;
