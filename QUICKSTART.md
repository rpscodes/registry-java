# Quick Start Guide

This guide will help you quickly run the Apicurio Registry Producer demo.

## Prerequisites

- Java 11+
- Maven 3.6+
- Kafka cluster accessible from your IDE environment
- Apicurio Registry running at: `https://service-registry-app-user1.apps.cluster-85992.85992.sandbox2969.opentlc.com/apis/registry/v3`

## Quick Steps

### 1. Set Environment Variable

```bash
export KAFKA_BOOTSTRAP_SERVERS=your-kafka-broker:9092
```

For OpenShift:
```bash
export KAFKA_BOOTSTRAP_SERVERS=your-kafka-service:9092
```

### 2. Build the Project

```bash
mvn clean package
```

### 3. Run the Application

```bash
./run.sh
```

Or directly:
```bash
java -jar target/apicurio-registry-producer-1.0.0.jar
```

## Application Menu

Once running, you'll see:

```
======================================
Apicurio Registry Producer Demo
======================================
1. Send invalid message (should fail)
2. Fetch and display schema from registry
3. Send valid message (should succeed)
4. Exit

Select scenario (1-4):
```

## Testing Scenarios

### Scenario 1: Send Invalid Message
Sends a message with `customer_id` as an integer instead of string. This demonstrates schema validation failure.

**Expected Behavior**: The message is serialized but when consumed by a schema-aware consumer, it will fail validation.

### Scenario 2: Fetch Schema
Retrieves and displays the full Avro schema from Apicurio Registry.

**Expected Output**: The complete Customer schema JSON definition.

### Scenario 3: Send Valid Message
Sends a properly formatted message that conforms to the schema.

**Expected Output**: "✓ Valid message sent successfully!" with the record details.

## Running on OpenShift IDE

When running in OpenShift's IDE environment:

1. Ensure your IDE has network access to:
   - Kafka brokers
   - Apicurio Registry URL

2. Set the environment variable:
   ```bash
   export KAFKA_BOOTSTRAP_SERVERS=your-kafka-bootstrap:9092
   ```

3. Run using one of the methods above

## Troubleshooting

**"KAFKA_BOOTSTRAP_SERVERS environment variable is not set"**
- Set the environment variable before running

**Cannot connect to registry**
- Verify network connectivity to the registry URL
- Check if the schema exists in the registry with the correct group/artifact IDs

**Schema not found (404)**
- Ensure the schema is registered in Apicurio Registry
- Verify group: `my-group`, artifact: `customer-record`, version: `1`

**Connection timeout to Kafka**
- Verify Kafka brokers are accessible from your IDE environment
- Check firewall settings and network policies
