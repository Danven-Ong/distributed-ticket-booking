# Scripts

| Script | Purpose |
| --- | --- |
| [import-legacy-payments.ps1](import-legacy-payments.ps1) | Import terminal V5 payments, preserving IDs. Not needed for fresh demos. |
| [m4-cutover/export.ps1](m4-cutover/export.ps1) | Read-only Booking/Payment export; quiesce writes and workers first. |
| [m4-cutover/rehearse.ps1](m4-cutover/rehearse.ps1) | Validate extraction in a disposable `m4_rehearsal_*` database. |
| [security-scan.ps1](security-scan.ps1) | Scan built JARs and project images. |

For legacy imports, keep Booking stopped until export verification and import
succeed; retain failed-verification backups.

## Migration rehearsal

Quiesce customer writes and workers for a coherent cross-store export. Run
`scripts/m4-cutover/export.ps1` with explicit Booking/Payment container, database
and user names. It uses separate read-only repeatable-read transactions, excludes
credentials/accounts/sessions, and writes to ignored `backups/`.

Create an empty disposable `m4_rehearsal_<suffix>` database and pass it and the
export folder to `scripts/m4-cutover/rehearse.ps1`. It rejects other names and
existing rehearsal schemas. One transaction copies and validates identities,
history, current ownership and financial bindings, preserving unresolved work
and reporting its count. Historical seats never replace the current allocation.

Rehearsal leaves source databases and provider identities untouched. It does not
activate Inventory; live ownership and financial-driver cutover still require a
verified maintenance, import and rollback procedure.

## Security scans

After building and starting a disposable stack, run:

```powershell
pwsh ./scripts/security-scan.ps1 -ComposeProject <project>
```

The digest-pinned Trivy scanner checks four executable JARs and every project image
without host credentials or the Docker socket. Keep builds/images unchanged during
scanning. Reports and the image-ID mapping are in `.cache/security/`; failed
replacements remove stale reports. Dependency identification is offline, but
vulnerability/index updates require network and can change findings between runs.

## Security and runtime images

HIGH/CRITICAL findings, including unfixed ones, fail security scans. Scanner, download
and missing-image failures also fail. Fix findings and rerun affected checks.
Exceptions require explicit review of the CVE, artifact/digest, exposure evidence,
mitigation, owner and expiry. None are approved; do not silently ignore findings.

Runtime patches are defined in the POMs and Dockerfiles: LZ4/Snappy overrides,
Ubuntu apt updates, and patched local Kafka/PostgreSQL images built from pinned
bases. Revisit overrides on upgrades. PostgreSQL replaces `gosu` with `su-exec`
in the entrypoint; verify both empty-volume initialization and retained-data
restart when changing that image.

## Message repair

To repair:

1. Stop the affected consumer. Inspect the original message and owning service's
   state, then fix compatible decoding or handling.
2. If successors are blocked on a sequence gap, reset the stopped group's affected
   partition to the quarantined offset and resume. Appending the predecessor behind
   the blocked offset cannot unblock it. Without blocked successors, replaying the
   original bytes/key to the input topic is also possible.
3. Preserve message/operation IDs and verify receipts and state. Never skip a domain
   sequence to clear lag. Changed business intent needs a corrective operation.

There is no automated repair command. If the original offset has expired, use
retained source/outbox/quarantine evidence to plan explicit owner-state recovery.
