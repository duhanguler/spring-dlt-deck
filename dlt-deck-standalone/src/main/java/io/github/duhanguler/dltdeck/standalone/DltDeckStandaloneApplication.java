package io.github.duhanguler.dltdeck.standalone;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Lean standalone production control-plane runtime for {@code spring-dlt-deck}.
 * Enables polyglot teams and Spring Boot 3.x / Java 17-21 estates to operate Kafka DLT triage,
 * four-eyes replay, Prometheus metrics, and opt-in MCP without embedding the starter in host services.
 */
@SpringBootApplication
public class DltDeckStandaloneApplication {

    public static void main(String[] args) {
        SpringApplication.run(DltDeckStandaloneApplication.class, args);
    }
}
