package com.elihusmails.camelplayground;

import java.io.IOException;
import java.io.Reader;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.yaml.snakeyaml.Yaml;

/**
 * The image each docker-compose.yml service runs, so the Testcontainers tests use
 * the same Postgres and Kafka versions as {@code docker compose up}. Dependabot
 * updates the versions in docker-compose.yml, and the tests follow without an edit.
 */
public final class ComposeImages {

    // Maven runs tests from the project directory, where docker-compose.yml lives
    private static final Path COMPOSE_FILE = Path.of("docker-compose.yml");

    private ComposeImages() {
    }

    /** The image of a service, such as {@code postgres:19-alpine} for "postgres". */
    @SuppressWarnings("unchecked")
    public static String of(String service) {
        try (Reader reader = Files.newBufferedReader(COMPOSE_FILE)) {
            Map<String, Object> compose = new Yaml().load(reader);
            Map<String, Object> services = (Map<String, Object>) compose.get("services");
            Map<String, Object> definition = (Map<String, Object>) services.get(service);
            if (definition == null || !(definition.get("image") instanceof String image)) {
                throw new IllegalStateException("No image for service '" + service + "' in " + COMPOSE_FILE);
            }
            return image;
        } catch (IOException e) {
            throw new UncheckedIOException("Can't read " + COMPOSE_FILE.toAbsolutePath(), e);
        }
    }
}
