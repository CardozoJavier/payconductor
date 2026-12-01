package io.payconductor.projection.infrastructure.consumer;

import static java.util.concurrent.TimeUnit.SECONDS;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.kafka.ConfluentKafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.utility.DockerImageName;

/**
 * Runs projection-service's ITs against a real Kafka broker and Postgres, on the images
 * docker-compose.yml runs, and points the application at them.
 *
 * <p>{@code payment.events} is created with {@value #PARTITIONS} partitions before the application
 * boots and subscribes. Broker auto-creation would make one partition, and consumption could not be
 * checked across partitions.
 *
 * <p>Only the bootstrap servers and the three datasource settings are returned. They outrank
 * application.properties and the environment, so an exported {@code KAFKA_BOOTSTRAP_SERVERS} or
 * {@code DB_USERNAME} can't redirect the IT, and every other setting stays the service's own. A
 * real Postgres is needed because Flyway connects at boot.
 */
public class KafkaPostgresTestResource implements QuarkusTestResourceLifecycleManager {

    /** The topic the {@code payment-events} channel reads, as application.properties names it. */
    static final String TOPIC = "payment.events";

    static final int PARTITIONS = 3;

    private final ConfluentKafkaContainer kafka =
            new ConfluentKafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.7.1"));

    private final PostgreSQLContainer<?> postgres =
            new PostgreSQLContainer<>(DockerImageName.parse("postgres:17-alpine"));

    @Override
    public Map<String, String> start() {
        Startables.deepStart(kafka, postgres).join();
        createTopic(kafka.getBootstrapServers());
        return Map.of(
                "kafka.bootstrap.servers", kafka.getBootstrapServers(),
                "quarkus.datasource.jdbc.url", postgres.getJdbcUrl(),
                "quarkus.datasource.username", postgres.getUsername(),
                "quarkus.datasource.password", postgres.getPassword());
    }

    @Override
    public void stop() {
        try {
            kafka.stop();
        } finally {
            postgres.stop();
        }
    }

    private static void createTopic(String bootstrapServers) {
        try (Admin admin = Admin.create(
                Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, PARTITIONS, (short) 1)))
                    .all()
                    .get(30, SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while creating " + TOPIC, e);
        } catch (ExecutionException | TimeoutException e) {
            throw new IllegalStateException(
                    "Could not create " + TOPIC + " with " + PARTITIONS + " partitions", e);
        }
    }
}
