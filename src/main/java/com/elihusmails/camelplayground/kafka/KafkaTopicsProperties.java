package com.elihusmails.camelplayground.kafka;

import java.util.List;
import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * The {@code kafka-topics} settings: the topics the app declares on startup (see
 * KafkaTopicDeclarer), each with its partition count and topic-level settings.
 *
 * @param declare           false to leave topics alone, as the unit tests do (they use no Kafka)
 * @param replicationFactor copies of each partition; 1, as compose runs one broker
 * @param topics            the topics
 */
@ConfigurationProperties("kafka-topics")
public record KafkaTopicsProperties(boolean declare, short replicationFactor, List<Topic> topics) {

    public KafkaTopicsProperties {
        topics = topics == null ? List.of() : List.copyOf(topics);
    }

    /**
     * @param name       the topic
     * @param partitions how many; the unit of parallelism, as each partition is read
     *                   by one consumer of a group at a time
     * @param config     topic-level settings, such as {@code cleanup.policy} or
     *                   {@code retention.ms}; anything not given keeps the broker's default
     */
    public record Topic(String name, int partitions, Map<String, String> config) {

        public Topic {
            config = config == null ? Map.of() : Map.copyOf(config);
        }
    }
}
