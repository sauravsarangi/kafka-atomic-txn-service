package com.example.saurav.service;

import org.springframework.stereotype.Service;

@Service
public class BusinessProcessor {

    /**
     * Pretend this is real business logic.
     * Keep it deterministic and ideally idempotent (especially if you later add DB writes).
     */
    public String process(String inputValue) {
        // Beginner-friendly logic:
        // - In real projects you'd parse JSON, enrich, validate, etc.
        try {
            Thread.sleep(1000);
        } catch (InterruptedException e) {
            // Good practice: restore interrupt flag and decide how to handle
            Thread.currentThread().interrupt();
            throw new RuntimeException("Interrupted while processing", e);
        }
        return "processed:" + inputValue;
    }
}
