package com.kafkademo;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.Random;
import java.util.Scanner;

/**
 * Partition-Aware Producer Demo
 * 
 * This producer demonstrates:
 * 1. How keys affect partition assignment
 * 2. Partition distribution with and without keys
 * 3. Custom partition assignment
 * 4. Monitoring partition distribution
 */
public class PartitionProducer {
    
    private static final Logger logger = LoggerFactory.getLogger(PartitionProducer.class);
    private static final String TOPIC_NAME = "partition-demo-topic";
    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final Random random = new Random();
    
    // Simulated user IDs for demonstration
    private static final String[] USER_IDS = {
        "user1", "user2", "user3", "user4", "user5"
    };
    
    public static void main(String[] args) {
        logger.info("Starting Partition Producer Demo...");
        
        try (KafkaProducer<String, String> producer = createProducer()) {
            
            Scanner scanner = new Scanner(System.in);
            
            printMenu();
            
            while (true) {
                System.out.print("\n> ");
                String input = scanner.nextLine().trim();
                
                if (input.equalsIgnoreCase("quit") || input.equalsIgnoreCase("q")) {
                    break;
                }
                
                switch (input) {
                    case "1":
                        sendMessagesWithKeys(producer);
                        break;
                    case "2":
                        sendMessagesWithoutKeys(producer);
                        break;
                    case "3":
                        sendMessagesForUser(producer, scanner);
                        break;
                    case "4":
                        sendBurst(producer);
                        break;
                    case "5":
                        sendCustom(producer, scanner);
                        break;
                    case "menu":
                        printMenu();
                        break;
                    default:
                        System.out.println("Invalid option. Type 'menu' to see options.");
                }
            }
            
            logger.info("Producer shutting down.");
            
        } catch (Exception e) {
            logger.error("Error in producer: ", e);
        }
    }
    
    private static void printMenu() {
        System.out.println("\n╔═══════════════════════════════════════════════════════════╗");
        System.out.println("║         Partition Producer Demo - Main Menu              ║");
        System.out.println("╠═══════════════════════════════════════════════════════════╣");
        System.out.println("║  1. Send messages WITH keys (same key → same partition)  ║");
        System.out.println("║  2. Send messages WITHOUT keys (random distribution)     ║");
        System.out.println("║  3. Send messages for specific user                      ║");
        System.out.println("║  4. Send burst of 20 messages (test load balancing)      ║");
        System.out.println("║  5. Send custom message (key:value)                      ║");
        System.out.println("║  menu - Show this menu                                   ║");
        System.out.println("║  quit - Exit                                             ║");
        System.out.println("╚═══════════════════════════════════════════════════════════╝");
        System.out.println("\nTopic: " + TOPIC_NAME + " (3 partitions)");
        System.out.println("Open Kafka UI: http://localhost:8080");
    }
    
    /**
     * Send messages with keys - demonstrates partition affinity
     */
    private static void sendMessagesWithKeys(KafkaProducer<String, String> producer) {
        System.out.println("\n→ Sending 5 messages WITH keys...");
        System.out.println("  (Same key always goes to same partition)\n");
        
        for (int i = 0; i < 5; i++) {
            String key = USER_IDS[i % USER_IDS.length];
            String value = "Message " + i + " from " + key;
            
            sendMessage(producer, key, value, i);
            
            try {
                Thread.sleep(500); // Small delay to see messages arrive
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        
        System.out.println("\n✓ Done! Check Kafka UI to see partition distribution.");
        System.out.println("  Notice: Messages with same key went to same partition!");
    }
    
    /**
     * Send messages without keys - demonstrates round-robin distribution
     */
    private static void sendMessagesWithoutKeys(KafkaProducer<String, String> producer) {
        System.out.println("\n→ Sending 5 messages WITHOUT keys...");
        System.out.println("  (Messages distributed round-robin across partitions)\n");
        
        for (int i = 0; i < 5; i++) {
            String value = "No-key message " + i;
            
            sendMessage(producer, null, value, i);
            
            try {
                Thread.sleep(500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        
        System.out.println("\n✓ Done! Check Kafka UI.");
        System.out.println("  Notice: Messages distributed evenly across partitions!");
    }
    
    /**
     * Send multiple messages for a specific user
     */
    private static void sendMessagesForUser(KafkaProducer<String, String> producer, Scanner scanner) {
        System.out.print("\nEnter user ID (e.g., user1, user2, ...): ");
        String userId = scanner.nextLine().trim();
        
        if (userId.isEmpty()) {
            System.out.println("Invalid user ID.");
            return;
        }
        
        System.out.println("\n→ Sending 3 messages for " + userId + "...");
        System.out.println("  (All will go to same partition - preserves order)\n");
        
        for (int i = 1; i <= 3; i++) {
            String value = "Order " + i + " for " + userId;
            sendMessage(producer, userId, value, i - 1);
            
            try {
                Thread.sleep(300);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
        
        System.out.println("\n✓ Done! All messages from " + userId + " are in same partition.");
        System.out.println("  This guarantees ordering for this user's messages!");
    }
    
    /**
     * Send a burst of messages to demonstrate load balancing
     */
    private static void sendBurst(KafkaProducer<String, String> producer) {
        System.out.println("\n→ Sending burst of 20 messages...");
        System.out.println("  (Mix of keyed and non-keyed messages)\n");
        
        for (int i = 0; i < 20; i++) {
            String key = (i % 2 == 0) ? USER_IDS[random.nextInt(USER_IDS.length)] : null;
            String value = "Burst message " + i + (key != null ? " from " + key : "");
            
            sendMessage(producer, key, value, i);
        }
        
        System.out.println("\n✓ Done! 20 messages sent.");
        System.out.println("  Check Kafka UI to see distribution across partitions.");
        System.out.println("  Watch how consumer group members share the load!");
    }
    
    /**
     * Send custom message with key
     */
    private static void sendCustom(KafkaProducer<String, String> producer, Scanner scanner) {
        System.out.print("\nEnter message (format: 'key:value' or just 'value'): ");
        String input = scanner.nextLine().trim();
        
        if (input.isEmpty()) {
            System.out.println("Message cannot be empty.");
            return;
        }
        
        String key = null;
        String value = input;
        
        if (input.contains(":")) {
            String[] parts = input.split(":", 2);
            key = parts[0].trim();
            value = parts[1].trim();
        }
        
        sendMessage(producer, key, value, 0);
        System.out.println("✓ Message sent!");
    }
    
    /**
     * Create and configure Kafka Producer
     */
    private static KafkaProducer<String, String> createProducer() {
        Properties props = new Properties();
        
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        
        // Producer reliability settings
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        props.put(ProducerConfig.RETRIES_CONFIG, 3);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        
        // Batching settings
        props.put(ProducerConfig.LINGER_MS_CONFIG, "10");
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        
        logger.info("Producer configured for topic: {}", TOPIC_NAME);
        logger.info("This topic has 3 partitions for demonstration");
        
        return new KafkaProducer<>(props);
    }
    
    /**
     * Send a single message with detailed logging
     */
    private static void sendMessage(KafkaProducer<String, String> producer, 
                                   String key, String value, int messageNum) {
        
        ProducerRecord<String, String> record = new ProducerRecord<>(
            TOPIC_NAME,
            key,
            value
        );
        
        producer.send(record, new Callback() {
            @Override
            public void onCompletion(RecordMetadata metadata, Exception exception) {
                if (exception == null) {
                    String keyInfo = (key != null) ? " [Key: " + key + "]" : " [No key]";
                    System.out.printf("  ✓ Sent to Partition %d (Offset: %d)%s%n",
                        metadata.partition(), 
                        metadata.offset(),
                        keyInfo
                    );
                    
                    logger.debug("Message sent - Partition: {}, Offset: {}, Key: {}", 
                        metadata.partition(), metadata.offset(), key);
                } else {
                    logger.error("Error sending message: ", exception);
                    System.err.println("  ✗ Failed: " + exception.getMessage());
                }
            }
        });
    }
}
