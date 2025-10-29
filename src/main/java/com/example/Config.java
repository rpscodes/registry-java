package com.example;

/**
 * Configuration constants shared across producer and consumer services.
 * Contains registry and Kafka connection settings.
 */
public class Config {
    // Registry configuration
    public static final String REGISTRY_URL = 
        "https://service-registry-app-user1.apps.cluster-gr246.gr246.sandbox5350.opentlc.com/apis/registry/v3";
    
    // Match artifact ID to topic name for SimpleTopicIdStrategy compatibility
    public static final String GROUP_ID = "my-group";  // Group where artifact is registered
    public static final String ARTIFACT_ID = "demo";  // Match topic name
    public static final String ARTIFACT_VERSION = "1";
    public static final String TOPIC_NAME = "demo";
    public static final String BOOTSTRAP_SERVERS = "kafka-kafka-bootstrap.kafka-user1.svc.cluster.local:9092";
}

