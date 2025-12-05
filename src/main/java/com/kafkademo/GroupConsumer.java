package com.kafkademo;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.util.*;

/**
 * Consumer Group Demo
 * 
 * This consumer demonstrates:
 * 1. Consumer group membership
 * 2. Partition assignment and rebalancing
 * 3. Load balancing across consumers
 * 4. Offset tracking per partition
 * 
 * Run multiple instances to see consumer groups in action!
 */
public class GroupConsumer {
    
    private static final Logger logger = LoggerFactory.getLogger(GroupConsumer.class);
    private static final String TOPIC_NAME = "partition-demo-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String GROUP_ID = "demo-consumer-group";
    
    private static volatile boolean running = true;
    private static String consumerName;
    private static Set<Integer> assignedPartitions = new HashSet<>();
    
    public static void main(String[] args) {
        // Allow custom consumer name via command line argument
        consumerName = (args.length > 0) ? args[0] : "Consumer-" + UUID.randomUUID().toString().substring(0, 8);
        
        logger.info("Starting Consumer: {}", consumerName);
        
        // Shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("{} - Shutdown signal received...", consumerName);
            running = false;
        }));
        
        try (KafkaConsumer<String, String> consumer = createConsumer()) {
            
            // Subscribe with rebalance listener to track partition assignments
            consumer.subscribe(
                Collections.singletonList(TOPIC_NAME),
                new RebalanceListener(consumerName)
            );
            
            printHeader();
            
            int messageCount = 0;
            long lastStatsTime = System.currentTimeMillis();
            
            // Main consumption loop
            while (running) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                
                if (records.isEmpty()) {
                    continue;
                }
                
                // Update partition assignment if changed
                updateAssignedPartitions(consumer);
                
                // Process messages
                for (ConsumerRecord<String, String> record : records) {
                    messageCount++;
                    processMessage(record, messageCount);
                }
                
                // Commit offsets
                consumer.commitSync();
                
                // Print statistics every 10 seconds
                if (System.currentTimeMillis() - lastStatsTime > 10000) {
                    printStats(messageCount, consumer);
                    lastStatsTime = System.currentTimeMillis();
                }
            }
            
            logger.info("{} - Shutting down. Total messages processed: {}", consumerName, messageCount);
            printShutdownStats(messageCount);
            
        } catch (Exception e) {
            logger.error("{} - Error in consumer: ", consumerName, e);
        }
    }
    
    private static void printHeader() {
        System.out.println("\n╔═══════════════════════════════════════════════════════════╗");
        System.out.println("║              Consumer Group Demo - " + String.format("%-18s", consumerName) + "║");
        System.out.println("╠═══════════════════════════════════════════════════════════╣");
        System.out.println("║  Topic: " + String.format("%-49s", TOPIC_NAME) + "║");
        System.out.println("║  Consumer Group: " + String.format("%-40s", GROUP_ID) + "║");
        System.out.println("║  Status: Waiting for partition assignment...             ║");
        System.out.println("╚═══════════════════════════════════════════════════════════╝");
        System.out.println("\n💡 TIP: Start multiple instances of this consumer to see");
        System.out.println("   partitions automatically rebalance across consumers!\n");
        System.out.println("   Command: mvn exec:java -Dexec.mainClass=\"com.kafkademo.GroupConsumer\" -Dexec.args=\"Consumer-2\"\n");
    }
    
    /**
     * Create and configure Kafka Consumer
     */
    private static KafkaConsumer<String, String> createConsumer() {
        Properties props = new Properties();
        
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        
        // Start from earliest if no offset exists
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        // Manual offset commit for better control
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        
        // Consumer session settings
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "10000");
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "3000");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "100");
        
        // Consumer identification for debugging
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, consumerName);
        
        logger.info("{} - Consumer configured", consumerName);
        
        return new KafkaConsumer<>(props);
    }
    
    /**
     * Update the set of assigned partitions
     */
    private static void updateAssignedPartitions(KafkaConsumer<String, String> consumer) {
        Set<TopicPartition> currentAssignment = consumer.assignment();
        Set<Integer> currentPartitions = new HashSet<>();
        
        for (TopicPartition tp : currentAssignment) {
            currentPartitions.add(tp.partition());
        }
        
        if (!currentPartitions.equals(assignedPartitions)) {
            assignedPartitions = currentPartitions;
        }
    }
    
    /**
     * Process a single message
     */
    private static void processMessage(ConsumerRecord<String, String> record, int messageNum) {
        String keyInfo = (record.key() != null) ? "[Key: " + record.key() + "]" : "[No key]";
        
        System.out.println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        System.out.printf("📨 Message #%d - Partition %d %s%n", 
            messageNum, record.partition(), keyInfo);
        System.out.printf("   Offset: %d | Timestamp: %d%n", 
            record.offset(), record.timestamp());
        System.out.printf("   Value: %s%n", record.value());
        System.out.println("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
        
        logger.info("{} - Processed message from partition {}, offset {}", 
            consumerName, record.partition(), record.offset());
        
        // Simulate processing time
        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
    
    /**
     * Print consumer statistics
     */
    private static void printStats(int messageCount, KafkaConsumer<String, String> consumer) {
        System.out.println("\n" + "═".repeat(60));
        System.out.println("📊 " + consumerName + " Statistics");
        System.out.println("═".repeat(60));
        System.out.println("Messages processed: " + messageCount);
        System.out.println("Assigned partitions: " + assignedPartitions);
        
        // Show current position for each partition
        for (Integer partition : assignedPartitions) {
            TopicPartition tp = new TopicPartition(TOPIC_NAME, partition);
            long position = consumer.position(tp);
            System.out.printf("  Partition %d: Current offset = %d%n", partition, position);
        }
        
        System.out.println("═".repeat(60) + "\n");
    }
    
    /**
     * Print shutdown statistics
     */
    private static void printShutdownStats(int messageCount) {
        System.out.println("\n╔═══════════════════════════════════════════════════════════╗");
        System.out.println("║                    Shutdown Summary                       ║");
        System.out.println("╠═══════════════════════════════════════════════════════════╣");
        System.out.printf("║  Consumer: %-47s║%n", consumerName);
        System.out.printf("║  Total Messages Processed: %-31d║%n", messageCount);
        System.out.printf("║  Partitions Handled: %-37s║%n", assignedPartitions);
        System.out.println("╚═══════════════════════════════════════════════════════════╝\n");
    }
    
    /**
     * Rebalance Listener - tracks partition assignments
     */
    static class RebalanceListener implements ConsumerRebalanceListener {
        
        private final String consumerName;
        
        public RebalanceListener(String consumerName) {
            this.consumerName = consumerName;
        }
        
        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            if (!partitions.isEmpty()) {
                System.out.println("\n⚠️  REBALANCING: Partitions being revoked...");
                for (TopicPartition partition : partitions) {
                    System.out.println("   - Lost partition: " + partition.partition());
                }
                logger.info("{} - Partitions revoked: {}", consumerName, partitions);
            }
        }
        
        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            if (!partitions.isEmpty()) {
                System.out.println("\n✅ REBALANCING COMPLETE: New partition assignment!");
                assignedPartitions.clear();
                for (TopicPartition partition : partitions) {
                    assignedPartitions.add(partition.partition());
                    System.out.println("   + Assigned partition: " + partition.partition());
                }
                System.out.println();
                logger.info("{} - Partitions assigned: {}", consumerName, partitions);
            }
        }
    }
}
