# Container build DNS investigation

11 November 2026. Reservation PR #6 at 96493f7 passed Maven/PostgreSQL checks and
Compose validation, but CI run 43047894388 failed building the runtime image.
Both the initial job 130616680013 and rerun job 130618371609 could not resolve
archive.ubuntu.com and security.ubuntu.com. apt-get update reported warnings and
returned success despite failed index downloads; the next install then failed
with the secondary error "Unable to locate package curl".

The preceding successful authentication run 42994823824 used the same hosted
runner image (ubuntu-26.04, 20261101.186.1) and the same runtime base-image digest
(a98128a57de944a72bd31fbc79b898edd5a5864d3652071d5bbd2160ab7d7dce). The failed
attempts ran in eastus and southcentralus; the successful one ran in eastus3.
The reservation commit changed neither Dockerfile, Compose nor the workflow.
These facts do not establish a runner-image regression or a region-specific cause.

A fresh disposable runtime base container locally resolved both hosts, including
as the _apt account, and fetched all Ubuntu indexes successfully without build
cache. This distinguishes a working local environment from failed hosted builds;
it does not diagnose DNS configuration on those already-terminated CI runners.

The diagnostic change makes apt-get update use --error-on=any so an index
failure stops at the actual cause. After a failed container build/start, CI will
capture resolver configuration and bounded lookups on the runner, in the runtime
base container and in a fresh uncached Docker build. The runtime probe also checks
the _apt account. Probe failures remain visible in logs but cannot override the
original failed step. This is diagnostic hardening, not a verified DNS repair.

No DNS servers, runner OS, network isolation, mirrors or application behavior are
changed. No automatic workflow rerun is added. Host/container/build lookup results
from a subsequent CI run should guide any targeted networking fix. Persistent
host failure, container-only failure and _apt-only failure need different remedies.

Reference: [Ubuntu apt-get options](https://manpages.ubuntu.com/manpages/noble/man8/apt-get.8.html)
documents --error-on=any; [Docker DNS behavior](https://docs.docker.com/engine/network/#dns-services)
explains host-derived and container DNS.

## Local verification of the diagnostic patch

- Workflow YAML parsed with the existing cached SnakeYAML library; the diagnostic
  step's failure-only condition was checked, and extracted shell passed bash -n.
- The exact embedded uncached Docker build probe ran successfully and printed
  resolver/lookups, including _apt lookup output.
- A disposable base container with deliberately invalid DNS reproduced failed
  index downloads. With --error-on=any and acquisition retries disabled for this
  negative test, apt-get update returned the expected error code 100.
- The modified real Dockerfile rebuilt successfully, executing its changed APT
  layer. Compose validation/start passed; app and PostgreSQL are healthy; UID 10001.
- Authenticated reservation HTTP smoke passed: create/replay, cross-user denial,
  occupied-seat conflict, invalid CSRF, release, retry after release and logout.
- At the user's subsequent request, the full local CI-equivalent sequence ran
  again at 23:38 Singapore time: Maven verify with the opt-in benchmark passed
  2 unit + 26 PostgreSQL integration tests with zero failures/errors/skips, then
  Compose validation/build/start, readiness and authenticated reservation HTTP
  smoke passed. Existing volumes were preserved. git diff --check passed.

Evidence is retained in ignored .cache/ci-network-local.log,
.cache/ci-network-negative.log, .cache/ci-dns-probe-build.log and
.cache/ci-network-build.log. These observations are local, not a green hosted CI
result. The original PR #6 run at 96493f7 failed; a subsequent run is needed to
observe hosted DNS behavior with these diagnostics present.

The full repeat's logs are .cache/ci-local-full.log and .cache/ci-local-compose.log.
It uses the local JDK/cache/Docker engine rather than emulating a GitHub-hosted
Ubuntu VM. It does not execute GitHub-only artifact upload or destructive CI
volume cleanup against the developer database. The real updated APT layer had
already built uncached earlier in this investigation; the repeat reused it.
