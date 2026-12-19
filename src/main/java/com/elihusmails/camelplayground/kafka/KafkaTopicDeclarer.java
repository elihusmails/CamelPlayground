package com.elihusmails.camelplayground.kafka;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Declares the app's Kafka topics on startup, the way an app declares its queues
 * and exchanges in RabbitMQ: a missing topic is created with its partitions and
 * settings, and an existing one has its settings brought up to date. It runs while
 * Spring creates its beans, so before Camel starts any route, and so before any
 * producer or consumer could create a topic with the broker's defaults.
 *
 * Partitions can only be added, never removed: adding some to a keyed topic moves
 * keys to different partitions, so messages for one key stop being in one order
 * across the change. A topic with more partitions than declared is left as it is.
 */
@Component
@ConditionalOnProperty(name = "kafka-topics.declare", havingValue = "true", matchIfMissing = true)
public class KafkaTopicDeclarer implements InitializingBean {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaTopicDeclarer.class);
    private static final long TIMEOUT_SECONDS = 30;

    private final KafkaTopicsProperties properties;
    private final String brokers;

    public KafkaTopicDeclarer(KafkaTopicsProperties properties,
                              @Value("${camel.component.kafka.brokers}") String brokers) {
        this.properties = properties;
        this.brokers = brokers;
    }

    @Override
    public void afterPropertiesSet() throws Exception {
        try (Admin admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, brokers))) {
            declare(admin);
        }
    }

    void declare(Admin admin) throws InterruptedException, ExecutionException, TimeoutException {
        Set<String> existing = admin.listTopics().names().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        List<NewTopic> missing = new ArrayList<>();
        List<KafkaTopicsProperties.Topic> present = new ArrayList<>();
        for (KafkaTopicsProperties.Topic topic : properties.topics()) {
            if (existing.contains(topic.name())) {
                present.add(topic);
            } else {
                missing.add(new NewTopic(topic.name(), topic.partitions(), properties.replicationFactor())
                    .configs(topic.config()));
            }
        }
        if (!missing.isEmpty()) {
            admin.createTopics(missing).all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
            missing.forEach(t -> LOG.info("Created Kafka topic {}: {} {}, settings {}", t.name(),
                t.numPartitions(), t.numPartitions() == 1 ? "partition" : "partitions", t.configs()));
        }
        if (!present.isEmpty()) {
            bringUpToDate(admin, present);
        }
    }

    private void bringUpToDate(Admin admin, Collection<KafkaTopicsProperties.Topic> topics)
            throws InterruptedException, ExecutionException, TimeoutException {
        Map<String, TopicDescription> descriptions = admin
            .describeTopics(topics.stream().map(KafkaTopicsProperties.Topic::name).toList())
            .allTopicNames().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        Map<ConfigResource, Config> configs = admin
            .describeConfigs(topics.stream().map(t -> resource(t.name())).toList())
            .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);

        for (KafkaTopicsProperties.Topic topic : topics) {
            int partitions = descriptions.get(topic.name()).partitions().size();
            if (partitions < topic.partitions()) {
                admin.createPartitions(Map.of(topic.name(), NewPartitions.increaseTo(topic.partitions())))
                    .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                LOG.warn("Kafka topic {} had {} partitions; increased to {}. Keys now map to different "
                    + "partitions than before", topic.name(), partitions, topic.partitions());
            } else if (partitions > topic.partitions()) {
                LOG.warn("Kafka topic {} has {} partitions, more than the {} declared; partitions cannot be "
                    + "removed, so it is left as it is", topic.name(), partitions, topic.partitions());
            }

            Config current = configs.get(resource(topic.name()));
            List<AlterConfigOp> changes = topic.config().entrySet().stream()
                .filter(e -> {
                    ConfigEntry entry = current.get(e.getKey());
                    return entry == null || !e.getValue().equals(entry.value());
                })
                .map(e -> new AlterConfigOp(new ConfigEntry(e.getKey(), e.getValue()), AlterConfigOp.OpType.SET))
                .toList();
            if (!changes.isEmpty()) {
                admin.incrementalAlterConfigs(Map.of(resource(topic.name()), changes))
                    .all().get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
                LOG.info("Updated Kafka topic {}: {}", topic.name(), changes.stream()
                    .map(op -> op.configEntry().name() + "=" + op.configEntry().value())
                    .collect(Collectors.joining(", ")));
            }
        }
    }

    private static ConfigResource resource(String topic) {
        return new ConfigResource(ConfigResource.Type.TOPIC, topic);
    }
}
