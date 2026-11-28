package com.danven.inventory.allocation;

import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

import java.util.UUID;

/** Advisory live availability; only allocation transactions reserve seats. */
@Service
public class SeatAvailabilityService {
    private final SeatAvailabilityRepository repository;

    public SeatAvailabilityService(SeatAvailabilityRepository repository) {
        this.repository = repository;
    }

    @Transactional(readOnly = true, timeout = 10)
    public SeatAvailabilityRepository.Snapshot get(UUID id) {
        return repository
                .find(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Catalog not installed"));
    }
}
