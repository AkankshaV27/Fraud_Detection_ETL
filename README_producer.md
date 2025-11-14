# Kafka Producer for Fraud Detection System

This Kafka producer generates realistic transaction data and sends it to Kafka for consumption by the fraud detection ETL pipeline.

## Setup

1. Install dependencies:
```bash
pip install -r requirements.txt
```

2. Update the connection string in `kafka_producer.py` with your actual Azure Event Hubs connection string.

## Usage

### Basic Usage
Before using the producer, update the Azure Event Hubs connection string in the code with your real credentials.

### Test Messages
Send a few test messages and exit:
```bash
python kafka_producer.py --test
```

### Continuous Sending
Send messages continuously at 1 message per second with mixed patterns:
```bash
python kafka_producer.py
```

### Custom Rate
Send 5 messages per second:
```bash
python kafka_producer.py --rate 5.0
```

### Specific Patterns
Send only suspicious transactions at 2 msgs/sec:
```bash
python kafka_producer.py --rate 2.0 --pattern suspicious
```

Send high-velocity transactions (good for testing velocity-based fraud detection):
```bash
python kafka_producer.py --rate 10.0 --pattern high_velocity
```

### Limited Messages
Send exactly 100 messages and stop:
```bash
python kafka_producer.py --rate 3.0 --max-messages 100
```

### Advanced Usage Examples
```bash
# High-velocity testing with specific count
python kafka_producer.py --rate 10.0 --pattern high_velocity --max-messages 50

# Mixed pattern with custom rate
python kafka_producer.py --rate 3.0 --pattern mixed --max-messages 100

# Normal transactions only
python kafka_producer.py --rate 1.0 --pattern normal --max-messages 20
```

## Message Schema

The producer generates messages matching the schema expected by the fraud detection ETL:

```json
{
    "txn_id": "txn_a1b2c3d4e5f6_123",
    "card_id": "card_4532123456789012", 
    "amount": 150.75,
    "is_foreign_txn": false
}
```

## Transaction Patterns

### Normal Transactions (70% in mixed mode)
- Amount: $10 - $500
- Foreign transaction probability: 25%
- Uses all available card IDs

### Suspicious Transactions (20% in mixed mode)  
- Amount: $500 - $5000
- Foreign transaction probability: 66%
- Higher amounts trigger fraud detection

### High Velocity Transactions (10% in mixed mode)
- Amount: $50 - $200
- Uses specific card IDs for velocity testing
- Multiple transactions from same cards in short time windows

## Configuration

Key configuration parameters in `kafka_producer.py`:

- `KAFKA_BOOTSTRAP_SERVERS`: Azure Event Hubs endpoint
- `KAFKA_TRANSACTIONS_TOPIC`: Topic name (default: "raw_transactions")
- `EVENT_HUBS_CONN_STRING`: Azure Event Hubs connection string
- `DEFAULT_CARDS`: List of card IDs for transaction generation

## Fraud Detection Integration

This producer is designed to work with the `fraud_detection_etl.py` pipeline:

1. **Message Format**: Matches exactly the JSON schema expected by the ETL
2. **Kafka Configuration**: Uses same Azure Event Hubs SASL_SSL configuration
3. **Transaction Patterns**: Generates data that will trigger different fraud scores:
   - Normal transactions → Low fraud scores (< 85)
   - Suspicious transactions → High fraud scores (≥ 85)
   - High velocity → Triggers velocity-based detection

## Monitoring

The producer logs:
- Connection status
- Messages sent/failed counts
- Progress updates every 10 messages
- Error details for troubleshooting

Use Ctrl+C for graceful shutdown that flushes remaining messages.

## Troubleshooting

### Common Issues

**1. SASL Authentication Errors (Connection reset during recv)**
```
Error: ConnectionError: Connection reset during recv
```
**Solution:** This typically means:
- Invalid Azure Event Hubs connection string
- Network connectivity issues
- Incorrect SASL configuration

**Fix:** Update the connection string in the code with your real Azure Event Hubs credentials

**2. No Azure Event Hubs Connection**
```
Error: Failed to connect to Azure Event Hubs
```
**Solutions:**
- Ensure you have created an Event Hubs namespace in Azure
- Create an Event Hub named 'raw_transactions'
- Update the connection string in the code with real credentials

**3. Import Errors**
```
ModuleNotFoundError: No module named 'kafka'
```
**Solution:** Install dependencies: `pip install kafka-python`

### Configuration for Production

To use with real Azure Event Hubs:

1. **Get your connection string** from Azure Portal
2. **Update the code:**
   ```python
   EVENT_HUBS_CONN_STRING = "Endpoint=sb://YOUR-NAMESPACE.servicebus.windows.net/;SharedAccessKeyName=YOUR-POLICY;SharedAccessKey=YOUR-KEY"
   ```
3. **Update bootstrap servers:**
   ```python
   AZURE_BOOTSTRAP_SERVERS = ["YOUR-NAMESPACE.servicebus.windows.net:9093"]
   ```
4. **Test the producer:** `python kafka_producer.py --test`