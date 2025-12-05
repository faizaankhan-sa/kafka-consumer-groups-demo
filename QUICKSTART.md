# Quick Start - Consumer Groups Demo

## 🚀 Start in 3 Minutes

### Step 1: Start Kafka
```bash
docker-compose up -d
```

### Step 2: Build
```bash
mvn clean compile
```

### Step 3: Run (3 terminals)

**Terminal 1 - Consumer:**
```bash
mvn exec:java -Dexec.mainClass="com.kafkademo.GroupConsumer"
```

**Terminal 2 - Producer:**
```bash
mvn exec:java -Dexec.mainClass="com.kafkademo.PartitionProducer"
```

**Terminal 3 - Browser:**
```
http://localhost:8080
```

---

## 🎯 Quick Experiments

### See Partition Distribution
In Producer, type: `1` (sends messages with keys)
Watch which partition each message goes to!

### Test Load Balancing
1. Keep Terminal 1 & 2 running
2. Open **Terminal 4**:
   ```bash
   mvn exec:java -Dexec.mainClass="com.kafkademo.GroupConsumer" -Dexec.args="Consumer-2"
   ```
3. Watch rebalancing happen!
4. In Producer, type: `4` (sends 20 messages)
5. See messages split between both consumers! 🎉

### Perfect Balance (3 consumers, 3 partitions)
**Terminal 5:**
```bash
mvn exec:java -Dexec.mainClass="com.kafkademo.GroupConsumer" -Dexec.args="Consumer-3"
```
Each consumer gets exactly 1 partition!

---

## 🔍 What to Watch

### In Consumer Terminals:
- ✅ Partition assignment messages
- ⚠️  Rebalancing notifications
- 📨 Messages being processed

### In Kafka UI:
- Go to **Consumers** → `demo-consumer-group`
- See all active consumers
- See which partitions each consumer owns
- Watch consumer lag

### In Producer:
Try each option (1-5) to see different behaviors!

---

## 💡 Key Concepts

| Concept | What It Means |
|---------|---------------|
| **Consumer Group** | Multiple consumers working together |
| **Partition** | Subdivision of a topic for parallel processing |
| **Rebalancing** | Redistributing partitions when consumers join/leave |
| **Message Key** | Determines which partition message goes to |
| **Ordering** | Guaranteed within partition, not across partitions |

---

## 🛑 Stop Everything
```bash
# Stop all terminals (Ctrl+C)
docker-compose down
```

---

## 📖 Full Details
See **README.md** for complete explanations and advanced experiments!
