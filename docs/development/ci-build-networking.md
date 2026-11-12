# Container build DNS investigation

## Final hosted outcome

The resolver change at a2d569b passed
[CI run 43052219590](https://github.com/Danven-Ong/distributed-ticket-booking/actions/runs/43052219590),
including tests, Compose, host DNS preflight, runtime-image build and stack smoke.
PR #6 is merged as bdfceb7. This verifies the fix in that hosted run; it does not
establish why the earlier upstream resolver failed. Pending-confirmation wording
below describes the investigation at that time and is superseded by this outcome.

## Original investigation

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

## Hosted evidence and targeted resolver change

Diagnostic run 43050668030 at 7c06c97 passed tests and Compose, then failed the
package-index fetch. Host lookups for both Ubuntu names also produced no answers
within their time bounds. The fresh Docker build used upstream 168.63.129.16 and
failed those lookups as well. The ordinary-container probe could not start because
BuildKit's cached base image was not tagged in Docker's runtime image store.
The failure is not confined to Docker; the reason the hosted resolver failed is
not established. APT --error-on=any correctly stops at the index-fetch error.

The replacement workflow sets the disposable CI VM's default network interface
to explicit DNS upstreams 1.1.1.1 and 8.8.8.8 using resolvectl, routes DNS through
that interface and flushes the resolver cache. Docker builds inherit the host's
upstream configuration. Both Ubuntu names must resolve before image building.
The step is bounded to one minute and replaces the larger diagnostic step.
It changes no developer-machine resolver, Compose networking or application code.

## Verification

A disposable local base container started with deliberately invalid DNS failed a
bounded Ubuntu lookup. Replacing only that container's resolver with the proposed
upstreams restored both Ubuntu lookups, _apt-user lookup and a fresh full package
index download. Evidence: ignored .cache/ci-dns-recovery.log. Workflow YAML parsing,
DNS-step ordering and extracted shell syntax checks passed. This demonstrates
local DNS recovery; it does not run systemd-resolved on the GitHub VM or prove
public resolver reachability from that environment. Hosted confirmation is pending.

Before the resolver-only workflow change, the full local CI-equivalent sequence
passed 2 unit + 26 PostgreSQL integration tests (benchmark enabled, no skips),
image build, healthy startup and authenticated reservation smoke. Runtime UID was
10001. Those application checks were not repeated for the resolver-only workflow
edit. Logs: .cache/ci-local-full.log and .cache/ci-local-compose.log.

References: [resolvectl](https://www.freedesktop.org/software/systemd/man/latest/resolvectl.html),
[Docker DNS](https://docs.docker.com/engine/network/#dns-services),
[APT error handling](https://manpages.ubuntu.com/manpages/noble/man8/apt-get.8.html),
[Cloudflare addresses](https://developers.cloudflare.com/1.1.1.1/ip-addresses/) and
[Google DNS addresses](https://developers.google.com/speed/public-dns/docs/using).
