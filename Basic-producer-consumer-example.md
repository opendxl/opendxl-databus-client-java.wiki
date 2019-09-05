## Producer Consumer Example

This sample demonstrates how to produce and consume messages from the DXL Databus client by using a DatabusProducer and DatabusConsumer in a running Kafka cluster. 

Code highlights are shown below:

### Sample Code

```java
    public static void main(String[] args) throws InterruptedException {
        LOG.info("Ctrl-C to finish");
        new BasicConsumerProducerExample().startExample();
    }

    public BasicConsumerProducerExample() {
        // Start Kafka cluster
        ClusterHelper
                .getInstance()
                .addBroker(9092)
                .zookeeperPort(2181)
                .start();

        // Prepare a Producer
        this.producer = getProducer();

        // Prepare a Consumer
        this.consumer = getConsumer();

        // Subscribe to topic
        this.consumer.subscribe(Collections.singletonList(consumerTopic));
        //this.consumer.subscribe(Arrays.asList("topic1","topic2"));

        this.executor = Executors.newFixedThreadPool(2);
    }

    public void startExample() throws InterruptedException {
        Runnable consumerTask = getConsumerTask();
        Runnable producerTask = getProducerTask();

        executor.submit(consumerTask);
        executor.submit(producerTask);

        Runtime.getRuntime().addShutdownHook(
                new Thread(
                        new Runnable() {
                            public void run() {
                                stopExample(executor);
                                LOG.info("Example finished");
                            }
                        }));
    }

    private Runnable getConsumerTask() {
        return () -> {
            try {
                LOG.info("Consumer started");
                while (!closed.get()) {

                    // Polling the databus
                    final ConsumerRecords<byte[]> records = consumer.poll(CONSUMER_TIME_CADENCE_MS);

                    // Iterate records
                    for (ConsumerRecord<byte[]> record : records) {

                        // Get headers as String
                        final StringBuilder headers = new StringBuilder().append("[");
                        record.getHeaders().getAll().forEach((k, v) -> headers.append("[" + k + ":" + v + "]"));
                        headers.append("]");

                        LOG.info("[CONSUMER <- KAFKA][MSG RCEIVED] ID " + record.getKey() +
                                " TOPIC:" + record.getComposedTopic() +
                                " KEY:" + record.getKey() +
                                " PARTITION:" + record.getPartition() +
                                " OFFSET:" + record.getOffset() +
                                " TIMESTAMP:" + record.getTimestamp() +
                                " HEADERS:" + headers +
                                " PAYLOAD:" + new String(record.getMessagePayload().getPayload()));
                    }
                    //consumer.commitSync();
                    consumer.commitAsync();
                }
            } catch (Exception e) {
                LOG.error(e.getMessage());
            } finally {
                consumer.unsubscribe();
                consumer.close();
                LOG.info("Consumer closed");
            }
        };
    }

    private Runnable getProducerTask() {
        return () -> {
            LOG.info("Producer started");
            while (!closed.get()) {

                // Prepare a record
                final String message = "Hello World at:" + LocalDateTime.now();

                // user should provide the encoding
                final byte[] payload = message.getBytes(Charset.defaultCharset());
                final ProducerRecord<byte[]> producerRecord = getProducerRecord(producerTopic, payload);

                // Send the record
                producer.send(producerRecord, new MyCallback(producerRecord.getRoutingData().getShardingKey()));
                LOG.info("[PPODUCER -> KAFKA][SENDING MSG] ID " + producerRecord.getRoutingData().getShardingKey() +
                        " TOPIC:" + TopicNameBuilder.getTopicName(producerTopic, null) +
                        " PAYLOAD:" + message);

                justWait(PRODUCER_TIME_CADENCE_MS);
            }
            producer.flush();
            producer.close();
            LOG.info("Producer closed");

        };
    }

```

The first step is instance the Kafka cluster to run the example.
The constructor method `ProducerMetricsExample()` is in charge to do that.
After that, the `startExample()` method creates a DatabusConsumer instance to  calling `getConsumer()`  method. For producer is the same approach, calling the method `getProducer()` to create an instance of DatabusProducer.


```java
    public Consumer<byte[]> getConsumer() {
        final Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfiguration.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consumerProps.put(ConsumerConfiguration.GROUP_ID_CONFIG, "consumer-group-1");
        consumerProps.put(ConsumerConfiguration.ENABLE_AUTO_COMMIT_CONFIG, "true");
        consumerProps.put(ConsumerConfiguration.SESSION_TIMEOUT_MS_CONFIG, "30000");
        consumerProps.put(ConsumerConfiguration.CLIENT_ID_CONFIG, "consumer-id-sample");
        return new DatabusConsumer<>(consumerProps, new ByteArrayDeserializer());
    }

    public Producer<byte[]> getProducer() {
        final Map config = new HashMap<String, Object>();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        config.put(ProducerConfig.CLIENT_ID_CONFIG, "producer-id-sample");
        config.put(ProducerConfig.LINGER_MS_CONFIG, "100");
        config.put(ProducerConfig.BATCH_SIZE_CONFIG, "150000");
        return new DatabusProducer<>(config, new ByteArraySerializer());
    }
```

DatabusConsumer and DatabusProducer are created with configurarion maps given as parameters.

DatabusConsumer recieves the following configuration:

| Config Parameter Name | Description                            |
| ------------------- | -------------------------------------- |
| `BOOTSTRAP_SERVERS_CONFIG`            | The Kafka broker and port to listen. |
| `GROUP_ID_CONFIG`            | The consumer group associated. |
| `ENABLE_AUTO_COMMIT_CONFIG`             | If autocommit be enable or no. |
| `SESSION_TIMEOUT_MS_CONFIG`             | The hearbeat interval in ms to check if the Kakfa broker is alive. |
| `CLIENT_ID_CONFIG`             | The related clientId. |

DatabusProducer recieves the following configuration:

| Config Parameter Name | Description                            |
| ------------------- | -------------------------------------- |
| `BOOTSTRAP_SERVERS_CONFIG`            | The Kafka broker and port to listen. |
| `CLIENT_ID_CONFIG`            | The related clientId. |
| `LINGER_MS_CONFIG`             | The amount of time in ms to wait for additional messages before sending the current batch. |
| `BATCH_SIZE_CONFIG`            | the amount of memory in bytes (not messages!)
that will be used for each batch. |

After that the consumer suscribes to a topic in the following line:

```java
    this.consumer.subscribe(Collections.singletonList(consumerTopic));
```

After the `BasicConsumerProducerExample()` constructor is executed, the 
`startExample()` method is called. This method calls two internal methods for producer and consumer: `getConsumerTask()` and `getProducerTask()`. Both methods execute threads, in order to produce and consume messages respectively.

Here in detail both methods will be explained:

### `getConsumerTask()`

```java
private Runnable getConsumerTask() {
        return () -> {
            try {
                LOG.info("Consumer started");
                while (!closed.get()) {

                    // Polling the databus
                    final ConsumerRecords<byte[]> records = consumer.poll(CONSUMER_TIME_CADENCE_MS);

                    // Iterate records
                    for (ConsumerRecord<byte[]> record : records) {

                        // Get headers as String
                        final StringBuilder headers = new StringBuilder().append("[");
                        record.getHeaders().getAll().forEach((k, v) -> headers.append("[" + k + ":" + v + "]"));
                        headers.append("]");

                        LOG.info("[CONSUMER <- KAFKA][MSG RCEIVED] ID " + record.getKey() +
                                " TOPIC:" + record.getComposedTopic() +
                                " KEY:" + record.getKey() +
                                " PARTITION:" + record.getPartition() +
                                " OFFSET:" + record.getOffset() +
                                " TIMESTAMP:" + record.getTimestamp() +
                                " HEADERS:" + headers +
                                " PAYLOAD:" + new String(record.getMessagePayload().getPayload()));
                    }
                    //consumer.commitSync();
                    consumer.commitAsync();
                }
            } catch (Exception e) {
                LOG.error(e.getMessage());
            } finally {
                consumer.unsubscribe();
                consumer.close();
                LOG.info("Consumer closed");
            }
        };
    }
```

Consumer runs until sample is stopped or an exception is triggered. When this happend the while loop breaks. Until that, the consumer polls the produced records.

```java
    final ConsumerRecords<byte[]> records = consumer.poll(CONSUMER_TIME_CADENCE_MS);
```

The `CONSUMER_TIME_CADENCE_MS` is the time, in milliseconds, spent waiting in poll if data is not available.

When the poll finish the consumer logs the data of the recieved messages and calls the commit method.

```java
    consumer.commitAsync();
```

`commitAsync()`, commits the last offset and carry on.

When the sample stops, unsuscribe and close method of the consumer are called. These methods do the following: 
- Unsubscribe from topics currently subscribed.
- Close the consumer. This will close the network connections and sockets.

```java
consumer.unsubscribe();
consumer.close();
```

### `getProducerTask()`

```java
private Runnable getProducerTask() {
        return () -> {
            LOG.info("Producer started");
            while (!closed.get()) {

                // Prepare a record
                final String message = "Hello World at:" + LocalDateTime.now();

                // user should provide the encoding
                final byte[] payload = message.getBytes(Charset.defaultCharset());
                final ProducerRecord<byte[]> producerRecord = getProducerRecord(producerTopic, payload);

                // Send the record
                producer.send(producerRecord, new MyCallback(producerRecord.getRoutingData().getShardingKey()));
                LOG.info("[PPODUCER -> KAFKA][SENDING MSG] ID " + producerRecord.getRoutingData().getShardingKey() +
                        " TOPIC:" + TopicNameBuilder.getTopicName(producerTopic, null) +
                        " PAYLOAD:" + message);

                justWait(PRODUCER_TIME_CADENCE_MS);
            }
            producer.flush();
            producer.close();
            LOG.info("Producer closed");

        };
    }
```