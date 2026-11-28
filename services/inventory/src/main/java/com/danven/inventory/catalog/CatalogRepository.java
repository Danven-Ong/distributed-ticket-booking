package com.danven.inventory.catalog;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.Optional;
import java.util.UUID;

/** Inventory-owned Catalog persistence; installation uses the caller's receipt/effects/outbox transaction. */
@Repository
class CatalogRepository {
    private final JdbcTemplate db;

    CatalogRepository(JdbcTemplate db) {
        this.db = db;
    }

    /**
     * Serializes publications even before an occurrence has a local row.
     *
     * @param occurrenceId immutable occurrence identity; caller must own a transaction
     */
    void lockOccurrence(UUID occurrenceId) {
        db.queryForObject(
                "SELECT pg_advisory_xact_lock(hashtextextended(?::text,0))", Object.class, occurrenceId.toString());
    }

    /**
     * @param occurrenceId occurrence identity
     * @param lock whether the caller needs a row lock for installation
     * @return installed metadata, or empty if the Catalog has not arrived
     */
    Optional<InstalledCatalog> find(UUID occurrenceId, boolean lock) {
        var rows =
                db.queryForList(
                        "SELECT occurrence_id,version,content_hash,installed_at FROM inventory.catalog WHERE occurrence_id=?"
                                + (lock ? " FOR UPDATE" : ""),
                        occurrenceId);
        if (rows.isEmpty()) return Optional.empty();
        var row = rows.getFirst();
        return Optional.of(
                new InstalledCatalog(
                        (UUID) row.get("occurrence_id"),
                        ((Number) row.get("version")).longValue(),
                        (String) row.get("content_hash"),
                        row.get("installed_at").toString()));
    }

    /**
     * Installs new definitions without rewriting an already installed equal/newer version.
     *
     * @param occurrenceId locked occurrence identity
     * @param version validated positive version
     * @param contentHash validated fingerprint
     * @param snapshot canonical serialized definitions
     */
    void install(UUID occurrenceId, long version, String contentHash, String snapshot) {
        db.update(
                """
            INSERT INTO inventory.catalog(occurrence_id,version,content_hash,snapshot) VALUES (?,?,?,?)
            ON CONFLICT(occurrence_id) DO UPDATE SET version=EXCLUDED.version,content_hash=EXCLUDED.content_hash,
              snapshot=EXCLUDED.snapshot,installed_at=clock_timestamp() WHERE inventory.catalog.version<EXCLUDED.version
            """,
                occurrenceId,
                version,
                contentHash,
                snapshot);
    }

    /**
     * @return fresh database time for the installation result
     */
    Instant now() {
        return db.queryForObject("SELECT clock_timestamp()", OffsetDateTime.class).toInstant();
    }

    /**
     * @param occurrenceId installed occurrence identity
     * @param version current local version
     * @param contentHash snapshot fingerprint
     * @param installedAt database timestamp text retained by the existing read API
     */
    record InstalledCatalog(UUID occurrenceId, long version, String contentHash, String installedAt) {}
}
