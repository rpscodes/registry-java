# Apicurio Registry Producer Demo

This is a simple Java Kafka producer that demonstrates integration with Apicurio Registry for Avro schema validation.

## Key Concept: Automatic Validation

**🚀 The Power of Apicurio Registry:** Schema validation happens **automatically** when you call `producer.send()`!

The `AvroKafkaSerializer` automatically:
1. **Fetches the schema** from the registry (artifact "demo" in group "my-group")
2. **Validates your data** against the registry schema
3. **Serializes** to Avro binary format
4. **Embeds the schema ID** in the message for consumers

**✅ No manual validation code needed** - the registry ensures data correctness automatically!

### How It Works

```
Your Code → producer.send() → AvroKafkaSerializer → Registry (gets schema) → Validates → Kafka
                                                              ↑
                                                              └── Single Source of Truth
```

When validation fails, the serializer throws an exception **automatically** - you don't need to write validation logic.

**Note:** The code does fetch the schema manually (line 98), but this is **ONLY** needed to construct the `GenericRecord` object structure (an Avro requirement). It's NOT for validation - real validation happens automatically in the serializer.

## Features

This producer supports interactive message sending with JSON input:

1. **Send Custom Message**: Allows you to input JSON messages interactively to experiment with valid and invalid schemas
2. **Fetch Schema**: Retrieves and displays the schema from Apicurio Registry
3. **Consume Messages**: Consumes and deserializes messages from the Kafka topic

## Prerequisites

- Java 11 or higher
- Maven 3.6 or higher
- Access to Kafka brokers
- Access to Apicurio Registry

## Configuration

The application is configured with the following defaults (can be modified in `App.java`):

- **Registry URL**: `https://service-registry-app-user1.apps.cluster-85992.85992.sandbox2969.opentlc.com/apis/registry/v3`
- **Group ID**: `my-group`
- **Artifact ID**: `customer-record`
- **Artifact Version**: `1`
- **Topic Name**: `demo`

## Schema

The schema being validated against is:

```json
{
  "type": "record",
  "name": "Customer",
  "namespace": "com.example.avro",
  "doc": "A sample Avro schema for a customer record",
  "fields": [
    {
      "name": "customer_id",
      "type": "string",
      "doc": "Unique identifier for the customer"
    },
    {
      "name": "first_name",
      "type": "string",
      "doc": "Customer's first name"
    },
    {
      "name": "last_name",
      "type": "string",
      "doc": "Customer's last name"
    },
    {
      "name": "email",
      "type": [
        "null",
        "string"
      ],
      "default": null,
      "doc": "Email address (optional)"
    },
    {
      "name": "age",
      "type": [
        "null",
        "int"
      ],
      "default": null,
      "doc": "Customer age (optional)"
    },
    {
      "name": "is_active",
      "type": "boolean",
      "default": true,
      "doc": "Whether the customer is active"
    },
    {
      "name": "signup_date",
      "type": {
        "type": "long",
        "logicalType": "timestamp-millis"
      },
      "doc": "Timestamp of when the customer signed up"
    }
  ]
}
```

## Building the Project

```bash
mvn clean package
```

## Running the Application

### Environment Variable

Set the Kafka bootstrap servers environment variable:

```bash
export KAFKA_BOOTSTRAP_SERVERS=your-kafka-broker:9092
```

For example, if running locally:
```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

### Execution

#### Option 1: Using the run script (Recommended)
```bash
./run.sh
```

#### Option 2: Direct execution with Maven
```bash
mvn exec:java -Dexec.mainClass="com.example.App"
```

#### Option 3: Using the packaged JAR
```bash
java -jar target/apicurio-registry-producer-1.0.0.jar
```

## Usage

When you run the application, you'll be presented with an interactive menu:

```
======================================
Apicurio Registry Producer Demo
======================================
1. Send custom message (JSON input)
2. Fetch and display schema from registry
3. Consume messages from topic
4. Exit

Select scenario (1-4):
```

### Scenario 1: Send Custom Message (JSON Input)
This allows you to interactively enter JSON messages to test schema validation. You can experiment with both valid and invalid message formats to see how schema validation works in real-time.

### Scenario 2: Fetch Schema
This retrieves the schema from Apicurio Registry and displays it.

### Scenario 3: Consume Messages
This consumes and deserializes messages from the Kafka topic.

## Sample JSON Messages

### Valid JSON Example

This example shows a properly formatted message that conforms to the schema:

```json
{
  "customer_id": "CUST-001",
  "first_name": "John",
  "last_name": "Doe",
  "email": "john.doe@example.com",
  "age": 30,
  "is_active": true,
  "signup_date": 1699123456789
}
```

**Key points:**
- `customer_id` is a string (required)
- `first_name` and `last_name` are strings (required)
- `email` is a string (optional - can be null or omitted)
- `age` is an integer (optional - can be null or omitted)
- `is_active` is a boolean (required, defaults to true if omitted)
- `signup_date` is a long timestamp in milliseconds (required, current timestamp used if omitted)

### Invalid JSON Examples

These examples demonstrate common schema validation errors:

#### Example 1: Wrong Type for customer_id
```json
{
  "customer_id": 12345,
  "first_name": "John",
  "last_name": "Doe",
  "email": "john.doe@example.com",
  "age": 30,
  "is_active": true,
  "signup_date": 1699123456789
}
```
**Error:** `customer_id` should be a string, not an integer.

#### Example 2: Missing Required Field
```json
{
  "customer_id": "CUST-001",
  "first_name": "John",
  "email": "john.doe@example.com",
  "age": 30,
  "is_active": true,
  "signup_date": 1699123456789
}
```
**Error:** `last_name` is required but missing.

#### Example 3: Wrong Type for age
```json
{
  "customer_id": "CUST-001",
  "first_name": "John",
  "last_name": "Doe",
  "email": "john.doe@example.com",
  "age": "thirty",
  "is_active": true,
  "signup_date": 1699123456789
}
```
**Error:** `age` should be an integer or null, not a string.

#### Example 4: Wrong Type for is_active
```json
{
  "customer_id": "CUST-001",
  "first_name": "John",
  "last_name": "Doe",
  "email": "john.doe@example.com",
  "age": 30,
  "is_active": "yes",
  "signup_date": 1699123456789
}
```
**Error:** `is_active` should be a boolean (true/false), not a string.

## Running on OpenShift

When running on OpenShift, ensure you have:

1. Proper network access to the Apicurio Registry
2. The `KAFKA_BOOTSTRAP_SERVERS` environment variable set to your OpenShift Kafka service
3. Appropriate service account permissions if required

## Troubleshooting

- **"KAFKA_BOOTSTRAP_SERVERS environment variable is not set"**: Set the environment variable before running
- **Cannot connect to registry**: Verify network connectivity and registry URL
- **Schema not found**: Ensure the schema is registered in Apicurio Registry with the correct group and artifact IDs
- **Serialization errors**: Ensure the schema matches between producer and registry




## DevSpaces

1. Check for Java versions
```
source "$HOME/.sdkman/bin/sdkman-init.sh"
sdk list java
```

2. Use java 17
```
sdk use java 17.0.3-tem
java --version
```

