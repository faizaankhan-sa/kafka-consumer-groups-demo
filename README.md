# Demo 02: Consumer Groups & Partitioning

This demo demonstrates **consumer groups**, **partition assignment**, and **load balancing** in Kafka.

## 🎯 What You'll Learn

### Kafka Concepts:
1. **Consumer Groups** - Multiple consumers working together
2. **Partition Assignment** - How Kafka distributes work
3. **Rebalancing** - What happens when consumers join/leave
4. **Message Ordering** - Guarantees within partitions
5. **Load Balancing** - Parallel processing across consumers
6. **Partition Keys** - How keys affect partition selection

---

## 📚 Key Concepts Explained

### Consumer Groups

A **consumer group** is a set of consumers that work together to consume a topic:

```
Topic: partition-demo-topic (3 partitions)

┌─────────────┐   ┌─────────────┐   ┌─────────────┐
│ Partition 0 │   │ Partition 1 │   │ Partition 2 │
└──────┬──────┘   └──────┬──────┘   └──────┬──────┘
       │                  │                  │
       └──────────┬───────┴────────┬─────────┘
                  │                │
          ┌───────▼──────┐  ┌──────▼───────┐
          │  Consumer 1  │  │  Consumer 2  │
          │ (Partitions  │  │ (Partition   │
          │   0, 1)      │  │     2)       │
          └──────────────┘  └──────────────┘
              Same Consumer Group
```

**Key Rules:**
- Each partition assigned to **ONE consumer** in the group
- One consumer can handle **multiple partitions**
- If consumers > partitions, some consumers are idle
- All consumers in a group share the `group.id`

---

### Partition Assignment Strategies

**Scenario 1: 1 Consumer, 3 Partitions**
```
Consumer-1: [P0, P1, P2]  ← Handles all partitions
```

**Scenario 2: 2 Consumers, 3 Partitions**
```
Consumer-1: [P0, P1]       ← Handles 2 partitions
Consumer-2: [P2]           ← Handles 1 partition
```

**Scenario 3: 3 Consumers, 3 Partitions (Optimal)**
```
Consumer-1: [P0]           ← Perfect balance
Consumer-2: [P1]
Consumer-3: [P2]
```

**Scenario 4: 4 Consumers, 3 Partitions**
```
Consumer-1: [P0]
Consumer-2: [P1]
Consumer-3: [P2]
Consumer-4: []             ← Idle (no partitions available)
```

---

### Message Ordering Guarantees

**✅ Guaranteed:** Order within a single partition
```
Partition 0: [msg1] → [msg2] → [msg3]  (always in this order)
```

**❌ NOT Guaranteed:** Order across different partitions
```
Partition 0: [msg1] → [msg3]
Partition 1: [msg2] → [msg4]
Consumer might see: msg1, msg2, msg3, msg4 OR msg2, msg1, msg3, msg4
```

**Solution:** Use **message keys**
- Messages with the same key go to the same partition
- Guarantees ordering for related messages

**Example:**
```
Messages for user1 (key="user1"):
  → All go to Partition 0
  → Processed in order

Messages for user2 (key="user2"):
  → All go to Partition 1
  → Processed in order
```

---

## 🚀 Setup Instructions

### 1. Start Kafka

```bash
docker-compose up -d
```

Wait 30 seconds, then verify:
```bash
docker-compose ps
```

### 2. Build Project

```bash
mvn clean compile
```

### 3. Open Kafka UI

Browser: **http://localhost:8080**

---

## 🎮 Running the Demo

### Experiment 1: Single Consumer

**Terminal 1 - Start Consumer:**
```bash
mvn exec:java -Dexec.mainClass="com.kafkademo.GroupConsumer"
```

**Terminal 2 - Start Producer:**
```bash
mvn exec:java -Dexec.mainClass="com.kafkademo.PartitionProducer"
```

**What to observe:**
- Consumer gets assigned ALL 3 partitions (P0, P1, P2)
- Check assignment in consumer output
- View in Kafka UI: Consumers tab → demo-consumer-group

**Try this in Producer:**
```
> 1   (Send messages with keys)
```

Watch the consumer receive all messages from all partitions.

---

### Experiment 2: Add Second Consumer (Rebalancing!)

**Keep Consumer 1 and Producer running**

**Terminal 3 - Start Second Consumer:**
```bash
mvn exec:java -Dexec.mainClass="com.kafkademo.GroupConsumer" -Dexec.args="Consumer-2"
```

**What happens:**
1. **Rebalancing triggered** - Kafka detects new consumer
2. **Partitions redistributed**:
   - Consumer-1 might get: [P0, P1]
   - Consumer-2 might get: [P2]
3. Both consumers show new assignment

**Now in Producer:**
```
> 4   (Send burst of 20 messages)
```

**Observe:**
- Messages split between Consumer-1 and Consumer-2
- Each consumer only processes messages from their assigned partitions
- **This is load balancing in action!**

**In Kafka UI:**
- Go to Consumers → demo-consumer-group
- See 2 members
- See partition assignment
- See consumer lag (should be 0 if keeping up)

---

### Experiment 3: Add Third Consumer (Perfect Balance)

**Terminal 4 - Start Third Consumer:**
```bash
mvn exec:java -Dexec.mainClass="com.kafkademo.GroupConsumer" -Dexec.args="Consumer-3"
```

**Result:**
- Another rebalancing
- Perfect distribution: Each consumer gets 1 partition
  - Consumer-1: [P0]
  - Consumer-2: [P1]
  - Consumer-3: [P2]

**Send more messages:**
```
> 4   (Burst of 20 messages)
```

Watch how messages are evenly distributed across all 3 consumers!

---

### Experiment 4: Remove a Consumer (Rebalancing Again)

**Stop Consumer-2 (Ctrl+C)**

**What happens:**
1. Kafka detects Consumer-2 is gone (heartbeat timeout ~10 seconds)
2. Rebalancing triggered
3. Partition 2 reassigned to remaining consumers
4. Messages continue flowing without interruption

**This demonstrates Kafka's resilience!**

---

### Experiment 5: Message Key Behavior

**In Producer, choose option 3:**
```
> 3
Enter user ID: user1
```

This sends 3 messages with key="user1"

**Observe:**
- All 3 messages go to the **same partition**
- Whichever consumer owns that partition processes all of them
- **Order is guaranteed** for user1's messages

**Try again with different user:**
```
> 3
Enter user ID: user2
```

These might go to a different partition (depending on hash).

---

## 📊 Understanding the Producer Menu

### Option 1: Messages WITH Keys
```
> 1
```
- Sends 5 messages with keys: user1, user2, user3, user4, user5
- **Same key → same partition**
- Demonstrates partition affinity

### Option 2: Messages WITHOUT Keys
```
> 2
```
- Sends 5 messages with no keys
- Kafka distributes round-robin across partitions
- Good for load balancing when order doesn't matter

### Option 3: Messages for Specific User
```
> 3
```
- All messages for one user go to same partition
- Guarantees ordering for that user
- Real-world use case: user actions, order processing

### Option 4: Burst Test
```
> 4
```
- Sends 20 messages quickly
- Mix of keyed and non-keyed
- Great for testing consumer load balancing

### Option 5: Custom Message
```
> 5
```
- Send your own message with optional key
- Format: `key:value` or just `value`

---

## 🔍 Monitoring in Kafka UI

### Topics View
1. Go to Topics → partition-demo-topic
2. Click "Messages" to browse all messages
3. Filter by partition to see distribution
4. Notice messages with same key in same partition

### Consumer Groups View
1. Go to Consumers → demo-consumer-group
2. See all active consumers (members)
3. View partition assignment per consumer
4. Check consumer lag:
   - **Lag = 0**: Consumer is caught up
   - **Lag > 0**: Consumer is behind (processing backlog)

### Overall Offset
Shows current position for each partition:
```
Partition 0: Offset 45  (processed 45 messages)
Partition 1: Offset 38  (processed 38 messages)
Partition 2: Offset 41  (processed 41 messages)
```

---

## 🧪 Advanced Experiments

### Experiment A: Test Throughput
1. Start 3 consumers
2. Send burst (option 4) repeatedly
3. Watch messages processed in parallel
4. Each consumer handles ~33% of the load

### Experiment B: Message Ordering
1. Send 5 messages with same key (option 3, user="testuser")
2. Note which partition they go to
3. Observe they're processed in order by assigned consumer
4. Stop that consumer
5. After rebalance, another consumer picks up where it left off

### Experiment C: Partition Overload
1. Start only 1 consumer
2. Send bursts rapidly
3. Watch consumer lag increase in Kafka UI
4. Add 2nd consumer
5. Watch lag decrease as work is shared

### Experiment D: Consumer Failure Recovery
1. Start 2 consumers
2. Send messages
3. Kill one consumer abruptly (Ctrl+C)
4. Watch rebalancing in remaining consumer
5. Messages continue processing without loss

---

## 🎓 Key Takeaways

### ✅ Consumer Groups Enable:
1. **Parallel Processing** - Multiple consumers process simultaneously
2. **Scalability** - Add more consumers to handle more load
3. **Fault Tolerance** - If one consumer dies, others take over
4. **Load Balancing** - Work distributed evenly

### ✅ Partitions Provide:
1. **Ordering** - Messages in same partition are ordered
2. **Parallelism** - Different partitions processed independently  
3. **Scalability** - More partitions = more parallel processing

### ✅ Message Keys Control:
1. **Partition Selection** - Same key → same partition
2. **Ordering Guarantees** - For related messages
3. **Data Locality** - Keep related data together

---

## 🐛 Troubleshooting

### Consumer not receiving messages?
```bash
# Check consumer group
# In Kafka UI: Consumers → demo-consumer-group
# Verify consumer is listed and has partition assignment
```

### Rebalancing taking too long?
```bash
# This is normal! Rebalancing can take 10-30 seconds
# Kafka waits for heartbeat timeout before declaring consumer dead
```

### Messages out of order?
```bash
# Are they in different partitions?
# Order only guaranteed within a single partition
# Use message keys to control partition assignment
```

### Consumer lag increasing?
```bash
# Producer sending faster than consumer can process
# Solution: Add more consumers to the group (up to # of partitions)
```

---

## 📈 Next Steps

After mastering this demo, you can explore:

1. **Demo 03: JSON Messages** - Send structured data
2. **Demo 04: Error Handling** - Dead letter queues, retries
3. **Demo 05: Kafka Streams** - Real-time stream processing
4. **Demo 06: Transactions** - Exactly-once semantics

---

## 🛑 Cleanup

Stop consumers (Ctrl+C in each terminal), then:

```bash
# Stop Kafka
docker-compose down

# Remove all data
docker-compose down -v
```

---

## 📚 Resources

- [Kafka Consumer Groups](https://kafka.apache.org/documentation/#consumergroups)
- [Partition Assignment Strategies](https://kafka.apache.org/documentation/#consumerconfigs_partition.assignment.strategy)
- [Rebalancing Protocol](https://kafka.apache.org/documentation/#consumerrebalance)

---

**Questions?** Review the code comments - they explain what each configuration does!
