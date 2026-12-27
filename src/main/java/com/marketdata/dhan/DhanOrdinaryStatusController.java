package com.marketdata.dhan;

import org.springframework.context.annotation.Conditional;
import org.springframework.http.CacheControl;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@Conditional(DhanAcquisition.class)
public class DhanOrdinaryStatusController {
    private final DhanGateway gateway;

    public DhanOrdinaryStatusController(DhanGateway gateway) {
        this.gateway = gateway;
    }

    @GetMapping("/api/v1/subscriptions/dhan-ordinary")
    public ResponseEntity<DhanGateway.OrdinaryReport> status(@RequestParam("maxAgeMillis") long maxAgeMillis) {
        if (maxAgeMillis <= 0) throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).body(gateway.ordinary(maxAgeMillis)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.SERVICE_UNAVAILABLE)));
    }
}
