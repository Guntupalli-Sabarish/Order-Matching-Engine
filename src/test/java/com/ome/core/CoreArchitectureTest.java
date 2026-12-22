package com.ome.core;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;

/**
 * Guards architectural rules:
 * - core, engine, and journal remain pure Java (no Spring, Jakarta, or Jackson imports)
 * - core reads no wall-clock time and uses no randomness
 */
class CoreArchitectureTest {

    private static final List<String> PURE_PACKAGES = List.of(
            "src/main/java/com/ome/core",
            "src/main/java/com/ome/engine",
            "src/main/java/com/ome/journal");

    private static final List<String> FORBIDDEN_IMPORTS = List.of(
            "import org.springframework.",
            "import jakarta.",
            "import com.fasterxml.");

    private static final List<String> FORBIDDEN_CORE_CALLS = List.of(
            "System.currentTimeMillis",
            "System.nanoTime",
            "Instant.now",
            "LocalDateTime.now",
            "OffsetDateTime.now",
            "ZonedDateTime.now",
            "Clock.",
            "Math.random",
            "java.util.Random",
            "ThreadLocalRandom",
            "SecureRandom",
            "UUID.randomUUID");

    @Test
    void pureJavaPackagesHaveNoFrameworkImports() throws IOException {
        List<String> violations = new ArrayList<>();
        for (String pkg : PURE_PACKAGES) {
            Path dir = Path.of(pkg);
            if (!Files.exists(dir)) {
                continue;
            }
            try (Stream<Path> paths = Files.walk(dir)) {
                for (Path file : paths.filter(p -> p.toString().endsWith(".java")).toList()) {
                    String content = Files.readString(file);
                    for (String forbidden : FORBIDDEN_IMPORTS) {
                        if (content.contains(forbidden)) {
                            violations.add(file + " contains forbidden import: " + forbidden);
                        }
                    }
                }
            }
        }
        assertTrue(violations.isEmpty(), () -> String.join("\n", violations));
    }

    @Test
    void corePackageUsesNoClockAndNoRandomness() throws IOException {
        List<String> violations = new ArrayList<>();
        Path dir = Path.of("src/main/java/com/ome/core");
        try (Stream<Path> paths = Files.walk(dir)) {
            for (Path file : paths.filter(p -> p.toString().endsWith(".java")).toList()) {
                String content = Files.readString(file);
                for (String forbidden : FORBIDDEN_CORE_CALLS) {
                    if (content.contains(forbidden)) {
                        violations.add(file + " contains forbidden call/import: " + forbidden);
                    }
                }
            }
        }
        assertTrue(violations.isEmpty(), () -> String.join("\n", violations));
    }
}
