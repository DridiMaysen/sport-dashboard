package com.sport.dashboard.web;

import com.sport.dashboard.kafka.SportEventProducer;
import com.sport.dashboard.model.Dashboard;
import com.sport.dashboard.model.SportEvent;
import com.sport.dashboard.service.DashboardStore;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api")
public class DashboardController {

    private final DashboardStore store;
    private final SportEventProducer producer;

    public DashboardController(DashboardStore store, SportEventProducer producer) {
        this.store = store;
        this.producer = producer;
    }

    @GetMapping("/dashboards/{sport}")
    public Dashboard getDashboard(@PathVariable String sport) {
        return store.getDashboard(sport);
    }

    @PostMapping("/events")
    public ResponseEntity<Void> publishEvent(@RequestBody SportEvent event) {
        producer.publish(event);
        return ResponseEntity.accepted().build();
    }
}