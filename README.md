# TG-Queue: Message Broker Standard over Telegram Infrastructure

**Version:** 0.2.0-draft  
**Status:** Draft  
**Date:** 2025-01-06

---

## 1. Overview

TG-Queue is a standard for implementing a message broker similar to Apache Kafka using Telegram infrastructure. Telegram provides persistence, guaranteed delivery, and push notifications out of the box.

### 1.1 Key Concepts

| TG-Queue Concept | Telegram Implementation | Kafka Analogy |
|------------------|------------------------|---------------|
| Topic | Supergroup with Forum mode | Topic |
| Message stream | Forum topic "messages" | Partition (single) |
| Offset | Telegram message_id | Offset |
| Producer | Bot (Bot API) | Producer |
| Consumer | Userbot (MTProto) | Consumer |
| Admin | Userbot (MTProto) | Admin client |

### 1.2 Design Decisions

- **Producer:** Bot API — official support, guaranteed delivery, simple implementation
- **Consumer:** MTProto (Telethon/Pyrogram) — ability to read message history from any offset
- **Admin:** MTProto — topic creation, retention management
- **Delivery semantics:** At-least-once
- **Consumer model:** Single active consumer per topic (exclusive access)
- **Ordering:** Telegram message_id provides global ordering within topic

### 1.3 Limitations

| Limitation | Value | Cause |
|------------|-------|-------|
| Write throughput | ~30 msg/sec per topic | Telegram Bot API rate limit |
| Message size (text) | 4096 characters | Telegram text message limit |
| Effective payload | ~4000 characters | Envelope overhead |

---

## 2. Message Format

### 2.1 Envelope Structure

```json
{
  "id": "string, required, unique message identifier (UUID)",
  "producer_id": "string, required, producer bot identifier",
  "ts": "integer, required, unix timestamp",
  "headers": "object, optional, key-value pairs",
  "encoding": "raw | gzip+base64",
  "payload": "string, required, message content"
}
```

### 2.2 Field Description

| Field | Type | Required | Description |
|-------|------|----------|-------------|
| `id` | string | yes | Unique message identifier (UUID v4 recommended) |
| `producer_id` | string | yes | Identifier of the producer bot (e.g., "bot_123456789") |
| `ts` | integer | yes | Unix timestamp of message creation |
| `headers` | object | no | Arbitrary key-value metadata |
| `encoding` | string | yes | Payload encoding: "raw" or "gzip+base64" |
| `payload` | string | yes | Message content |

### 2.3 Encoding Recommendations

**For text payload:**
- Use `encoding: "raw"`
- Effective limit: ~4000 characters

**For binary or large payload:**
```
payload → gzip compress → base64 encode → envelope.payload
```
- Use `encoding: "gzip+base64"`
- Compression ratio for text/JSON: 3-10x
- Base64 expansion: ~1.33x
- Effective limit: ~10-20KB of original text (depends on compressibility)

### 2.4 Example Messages

**Simple text message:**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440000",
  "producer_id": "bot_123456789",
  "ts": 1705312500,
  "headers": {"content-type": "text/plain"},
  "encoding": "raw",
  "payload": "Hello, world!"
}
```

**Compressed JSON message:**
```json
{
  "id": "550e8400-e29b-41d4-a716-446655440001",
  "producer_id": "bot_123456789",
  "ts": 1705312501,
  "headers": {"content-type": "application/json"},
  "encoding": "gzip+base64",
  "payload": "H4sIAAAAAAAAA6tWKkktLlGyUlAqS8wpTtVRSs7PS..."
}
```

---

## 3. Infrastructure Structure

### 3.1 Topic = Telegram Supergroup

One TG-Queue topic corresponds to one Telegram Supergroup with Forum mode enabled.

```
[TG Supergroup: "{topic-name}-stream"]
│
├── Topic: messages                 // Main message stream
│
├── Topic: __meta                   // Topic configuration
│
├── Topic: __consumer_state         // Active consumer + waiting queue
│
├── Topic: __consumer_offsets       // Committed offsets
│
└── Topic: __producer_registry      // Producer registration (optional)
```

### 3.2 Service Topics

#### 3.2.1 `messages`

Main data stream. Producers write messages in envelope format.

#### 3.2.2 `__meta`

Topic configuration. Single message (updated via edit or new message):

```json
{
  "version": "1.0",
  "created_at": 1705312200,
  "retention": {
    "type": "time | count | none",
    "max_age_seconds": 86400,
    "max_count": 10000
  },
  "settings": {
    "require_producer_registration": true,
    "consumer_heartbeat_timeout_ms": 30000,
    "consumer_heartbeat_interval_ms": 10000,
    "consumer_confirmation_delay_ms": 2000,
    "max_payload_bytes": 4000
  }
}
```

#### 3.2.3 `__consumer_state`

Consumer state. Append-only log of state changes.

**Message structure:**

```json
{
  "prev_msg_id": 100,
  "active_consumer": {
    "consumer_id": "consumer_bot_123",
    "claimed_at": 1705312500,
    "last_heartbeat": 1705312800
  },
  "waiting_queue": [
    {"consumer_id": "consumer_bot_456", "queued_at": 1705312600},
    {"consumer_id": "consumer_bot_789", "queued_at": 1705312700}
  ]
}
```

| Field | Type | Description |
|-------|------|-------------|
| `prev_msg_id` | integer | Telegram message_id of state this update is based on |
| `active_consumer.consumer_id` | string | Active consumer identifier |
| `active_consumer.claimed_at` | integer | Unix timestamp when slot was claimed |
| `active_consumer.last_heartbeat` | integer | Unix timestamp of last heartbeat |
| `waiting_queue` | array | Queue of waiting consumers |

**Ordering guarantee:** Telegram assigns monotonically increasing `message_id` to each message. The message with highest `message_id` represents current state.

**Initial state (when topic is created):**

```json
{
  "prev_msg_id": 0,
  "active_consumer": null,
  "waiting_queue": []
}
```

#### 3.2.4 `__consumer_offsets`

Committed offsets history. Append-only:

```json
{"consumer_id": "consumer_bot_123", "offset": 1050, "ts": 1705312500}
{"consumer_id": "consumer_bot_123", "offset": 1055, "ts": 1705312510}
{"consumer_id": "consumer_bot_456", "offset": 1055, "ts": 1705312800}
```

| Field | Type | Description |
|-------|------|-------------|
| `consumer_id` | string | Consumer that committed |
| `offset` | integer | Telegram message_id of last processed message |
| `ts` | integer | Unix timestamp of commit |

#### 3.2.5 `__producer_registry`

Producer registration (optional, when `require_producer_registration: true`):

```json
{"producer_id": "bot_111", "registered_at": 1705312000, "last_heartbeat": 1705312500}
{"producer_id": "bot_222", "registered_at": 1705312100, "last_heartbeat": 1705312550}
```

---

## 4. Ordering and Conflict Resolution

### 4.1 Telegram message_id as Global Order

Telegram assigns unique, monotonically increasing `message_id` to each message within a chat. This provides:

- **Total ordering:** All messages have unambiguous order
- **No distributed coordination needed:** Telegram handles sequencing
- **Conflict resolution:** Higher message_id wins

### 4.2 Optimistic Locking with prev_msg_id

Each state update includes `prev_msg_id` — the message_id of the state it was based on.

**Purpose:**
- Detect concurrent modifications
- Provide audit trail of state transitions
- Enable conflict detection

**Example — normal update:**
```
msg_id: 100  {prev_msg_id: 99,  active: A, last_heartbeat: T1}
msg_id: 101  {prev_msg_id: 100, active: A, last_heartbeat: T2}  // heartbeat
msg_id: 102  {prev_msg_id: 101, active: A, last_heartbeat: T3}  // heartbeat
```

**Example — conflict detected:**
```
msg_id: 100  {prev_msg_id: 99, active: null}

msg_id: 101  {prev_msg_id: 100, active: A}  // A based on 100
msg_id: 102  {prev_msg_id: 100, active: B}  // B also based on 100 — conflict!

Both have prev_msg_id: 100 → concurrent write detected
Winner: B (message_id 102 > 101)
```

### 4.3 Winner Determination

**Rule: highest message_id wins.**

When multiple consumers write claims based on same `prev_msg_id`:
1. All writes succeed (append-only)
2. Each consumer waits `CONFIRMATION_DELAY`
3. Each consumer reads latest state (highest message_id)
4. Only the consumer who sees themselves as active proceeds
5. Others join waiting queue

---

## 5. Constants

| Parameter | Value | Description |
|-----------|-------|-------------|
| `CONFIRMATION_DELAY` | 2000 ms | Wait time after claim before starting consumption |
| `HEARTBEAT_INTERVAL` | 10000 ms | How often active consumer sends heartbeat |
| `HEARTBEAT_TIMEOUT` | 30000 ms | Consumer considered dead after this time without heartbeat |
| `POLL_INTERVAL` | 1000 ms | Pause between poll() calls |
| `BATCH_SIZE` | 100 | Messages per poll() call |
| `WAIT_CHECK_INTERVAL` | 5000 ms | How often waiting consumer checks for available slot |

---

## 6. Producer API

### 6.1 Operations

| Operation | Description |
|-----------|-------------|
| `register()` | Register in __producer_registry |
| `produce(payload, headers, encoding)` | Send message to topic |
| `heartbeat()` | Update activity status |
| `unregister()` | Remove from registry |

### 6.2 register()

```
CREATE registration = {
    producer_id: THIS.producer_id,
    registered_at: NOW,
    last_heartbeat: NOW
}

SEND registration AS message TO __producer_registry topic
```

### 6.3 produce(payload, headers, encoding)

```
IF encoding == "gzip+base64"
    COMPRESS payload USING gzip
    ENCODE payload TO base64

CREATE envelope = {
    id: GENERATE_UUID(),
    producer_id: THIS.producer_id,
    ts: NOW,
    headers: headers OR {},
    encoding: encoding,
    payload: payload
}

VALIDATE envelope.size <= 4096 characters
IF validation fails
    THROW "Message too large"

SEND envelope AS message TO messages topic

RETURN {
    message_id: envelope.id,
    offset: telegram_message_id FROM send result
}
```

### 6.4 heartbeat()

```
CREATE heartbeat_record = {
    producer_id: THIS.producer_id,
    registered_at: THIS.registered_at,
    last_heartbeat: NOW
}

SEND heartbeat_record AS message TO __producer_registry topic
```

### 6.5 unregister()

```
CREATE unregister_record = {
    producer_id: THIS.producer_id,
    unregistered_at: NOW
}

SEND unregister_record AS message TO __producer_registry topic
```

---

## 7. Consumer API

### 7.1 Operations

| Operation | Description |
|-----------|-------------|
| `connect()` | Establish MTProto connection |
| `subscribe()` | Become active consumer or join waiting queue |
| `poll(limit)` | Get messages starting from current_offset |
| `commit(offset)` | Save processed offset |
| `heartbeat()` | Confirm activity |
| `unsubscribe()` | Release slot |

### 7.2 subscribe()

```
READ latest state FROM __consumer_state topic
STORE state.message_id AS prev_msg_id

IF state.active_consumer IS NOT NULL
   AND NOT is_heartbeat_expired(state.active_consumer)
    // Slot is occupied by active consumer
    CALL join_waiting_queue(prev_msg_id)
    RETURN is_active = FALSE

// Slot is free or heartbeat expired — try to claim

CREATE new_state = {
    prev_msg_id: prev_msg_id,
    active_consumer: {
        consumer_id: THIS.consumer_id,
        claimed_at: NOW,
        last_heartbeat: NOW
    },
    waiting_queue: state.waiting_queue WITHOUT THIS.consumer_id
}

SEND new_state AS message TO __consumer_state topic

// ════════════════════════════════════════════════════════
// CONFIRMATION PHASE — wait for potential concurrent writes
// ════════════════════════════════════════════════════════

WAIT CONFIRMATION_DELAY

READ latest state FROM __consumer_state topic

IF state.active_consumer.consumer_id == THIS.consumer_id
    // Confirmed — we are active (our message has highest message_id)
    READ last committed offset FROM __consumer_offsets topic
    SET current_offset = last committed offset OR 0
    RETURN is_active = TRUE
ELSE
    // Lost race — someone else's message has higher message_id
    CALL join_waiting_queue(state.message_id)
    RETURN is_active = FALSE
```

### 7.3 join_waiting_queue(prev_msg_id)

```
READ current state FROM __consumer_state topic

IF THIS.consumer_id NOT IN state.waiting_queue
    APPEND {consumer_id: THIS.consumer_id, queued_at: NOW} TO state.waiting_queue

CREATE new_state = {
    prev_msg_id: prev_msg_id,
    active_consumer: state.active_consumer,
    waiting_queue: updated waiting_queue
}

SEND new_state AS message TO __consumer_state topic
```

### 7.4 poll(limit)

```
IF NOT is_active
    THROW "Not active consumer"

FETCH messages FROM messages topic
    WHERE message_id > current_offset
    ORDER BY message_id ASC
    LIMIT limit

SET result = empty list

FOR EACH message IN fetched messages
    TRY
        PARSE message.text AS envelope
        
        IF envelope.encoding == "gzip+base64"
            DECODE envelope.payload FROM base64
            DECOMPRESS envelope.payload USING gzip
        
        APPEND {offset: message.id, envelope: envelope} TO result
    CATCH parse error
        LOG warning "Invalid message at offset {message.id}"
        SKIP message

RETURN result
```

### 7.5 commit(offset)

```
CREATE commit_record = {
    consumer_id: THIS.consumer_id,
    offset: offset,
    ts: NOW
}

SEND commit_record AS message TO __consumer_offsets topic

SET current_offset = offset
```

### 7.6 heartbeat()

```
READ latest state FROM __consumer_state topic
STORE state.message_id AS prev_msg_id

IF state.active_consumer.consumer_id != THIS.consumer_id
    // Someone took over the slot
    SET is_active = FALSE
    RETURN FALSE

CREATE new_state = {
    prev_msg_id: prev_msg_id,
    active_consumer: {
        consumer_id: THIS.consumer_id,
        claimed_at: state.active_consumer.claimed_at,
        last_heartbeat: NOW
    },
    waiting_queue: state.waiting_queue
}

SEND new_state AS message TO __consumer_state topic

RETURN TRUE
```

### 7.7 unsubscribe()

```
READ current state FROM __consumer_state topic
STORE state.message_id AS prev_msg_id

SET new_active_consumer = state.active_consumer

IF state.active_consumer.consumer_id == THIS.consumer_id
    SET new_active_consumer = NULL

CREATE new_state = {
    prev_msg_id: prev_msg_id,
    active_consumer: new_active_consumer,
    waiting_queue: state.waiting_queue WITHOUT THIS.consumer_id
}

SEND new_state AS message TO __consumer_state topic

SET is_active = FALSE
```

### 7.8 is_heartbeat_expired(active_consumer)

```
RETURN (NOW - active_consumer.last_heartbeat) > HEARTBEAT_TIMEOUT
```

### 7.9 read_last_offset()

```
READ last message FROM __consumer_offsets topic

IF message exists
    PARSE AS commit_record
    RETURN commit_record.offset
ELSE
    RETURN 0
```

---

## 8. Consumer Lifecycle

### 8.1 Main Loop

```
MAIN:
    CALL connect()
    
    is_active = CALL subscribe()
    
    IF NOT is_active
        ENTER waiting_loop()
    
    ENTER consumption_loop()
```

### 8.2 Consumption Loop

```
CONSUMPTION_LOOP:
    START background task: CALL heartbeat() EVERY HEARTBEAT_INTERVAL
    
    LOOP
        // Verify still active
        READ state FROM __consumer_state topic
        
        IF state.active_consumer.consumer_id != THIS.consumer_id
            STOP heartbeat background task
            ENTER waiting_loop()
        
        // Get messages
        messages = CALL poll(limit: BATCH_SIZE)
        
        IF messages IS empty
            WAIT POLL_INTERVAL
            CONTINUE
        
        // Process messages
        FOR EACH msg IN messages
            PROCESS msg.envelope.payload
        
        // Commit last offset
        CALL commit(messages.last.offset)
        
        WAIT POLL_INTERVAL
    END LOOP
```

### 8.3 Waiting Loop

```
WAITING_LOOP:
    LOOP
        WAIT WAIT_CHECK_INTERVAL
        
        READ state FROM __consumer_state topic
        
        IF state.active_consumer IS NULL
           OR is_heartbeat_expired(state.active_consumer)
            
            is_active = CALL subscribe()
            
            IF is_active
                ENTER consumption_loop()
    END LOOP
```

---

## 9. Consumer Exclusivity

### 9.1 Problem

Only one consumer should process messages at a time. Multiple consumers trying to claim the slot simultaneously must be handled correctly in a distributed environment without central coordination.

### 9.2 Solution: Confirm Before Consume

Telegram's monotonically increasing message_id provides natural ordering. Combined with confirmation delay, this ensures only one consumer becomes active.

```
┌──────────────────────────────────────────────────────────────────────┐
│                     Consumer Claim Sequence                          │
├──────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  Initial state (msg_id: 100): {active: null}                         │
│                                                                      │
│  Consumer A                              Consumer B                  │
│      │                                       │                       │
│      │  T0: READ state                       │                       │
│      │      msg_id: 100, active: null        │                       │
│      │                                       │                       │
│      │                          T0: READ state                       │
│      │                              msg_id: 100, active: null        │
│      │                                       │                       │
│      │  T1: WRITE claim                      │                       │
│      │      {prev_msg_id: 100, active: A}    │                       │
│      │      → receives msg_id: 101           │                       │
│      │                                       │                       │
│      │                          T1: WRITE claim                      │
│      │                              {prev_msg_id: 100, active: B}    │
│      │                              → receives msg_id: 102           │
│      │                                       │                       │
│      │  T1: START wait 2 sec                 │                       │
│      │                                       │                       │
│      │                          T1: START wait 2 sec                 │
│      │                                       │                       │
│      │  T3: READ latest state                │                       │
│      │      msg_id: 102, active: B           │                       │
│      │      "I lost" → join queue            │                       │
│      │                                       │                       │
│      │                          T3: READ latest state                │
│      │                              msg_id: 102, active: B           │
│      │                              "I won" → start consuming        │
│                                                                      │
└──────────────────────────────────────────────────────────────────────┘
```

### 9.3 Conflict Detection via prev_msg_id

Both claims have `prev_msg_id: 100` — this indicates concurrent writes:

```
msg_id: 100  {prev_msg_id: 99,  active: null}
msg_id: 101  {prev_msg_id: 100, active: A}  ← conflict
msg_id: 102  {prev_msg_id: 100, active: B}  ← conflict (same prev_msg_id)
```

Conflict is resolved by message_id ordering: B wins (102 > 101).

### 9.4 Guarantees

| Situation | Result |
|-----------|--------|
| Two consumers start simultaneously | Both write claims, one gets higher msg_id, other joins queue |
| Consumer A active, B tries to claim | B sees A active with fresh heartbeat, joins queue |
| Consumer A dies (heartbeat expired) | First to write claim after expiry wins |
| Race on expired heartbeat | All write claims, highest msg_id wins |

### 9.5 No Duplicate Processing Window

Unlike optimistic schemes without confirmation delay, this approach guarantees:
- **Zero overlap:** No window where two consumers process messages
- **Clean handoff:** Previous consumer stops before new one starts
- **Simple implementation:** No distributed locks or consensus needed

---

## 10. Heartbeat Mechanism

### 10.1 Purpose

Demonstrate that active consumer is alive. If heartbeat not updated for longer than `HEARTBEAT_TIMEOUT`, consumer is considered dead and slot becomes available.

### 10.2 Timeline Example

```
T0:      Consumer A claims slot
         msg_id: 101 {prev_msg_id: 100, active: {id: A, claimed_at: T0, last_heartbeat: T0}}

T10:     Consumer A heartbeat
         msg_id: 102 {prev_msg_id: 101, active: {id: A, claimed_at: T0, last_heartbeat: T10}}

T20:     Consumer A heartbeat
         msg_id: 103 {prev_msg_id: 102, active: {id: A, claimed_at: T0, last_heartbeat: T20}}

T30:     Consumer A heartbeat
         msg_id: 104 {prev_msg_id: 103, active: {id: A, claimed_at: T0, last_heartbeat: T30}}

T35:     Consumer A crashes (no more heartbeats)

T60:     Consumer B checks state
         Reads msg_id: 104, last_heartbeat: T30
         NOW - T30 = 30 sec >= HEARTBEAT_TIMEOUT
         → Consumer A considered dead
         → Consumer B writes claim with prev_msg_id: 104
```

---

## 11. Retention

### 11.1 Configuration

Defined in `__meta` topic:

```json
{
  "retention": {
    "type": "time | count | none",
    "max_age_seconds": 86400,
    "max_count": 10000
  }
}
```

| Type | Behavior |
|------|----------|
| `time` | Delete messages older than `max_age_seconds` |
| `count` | Keep only last `max_count` messages |
| `none` | No automatic deletion |

### 11.2 Implementation

Retention is executed by external admin process (MTProto):

```
RETENTION_JOB (runs periodically):
    READ config FROM __meta topic
    
    IF config.retention.type == "none"
        RETURN
    
    READ all messages FROM messages topic
    
    IF config.retention.type == "time"
        SET threshold = NOW - config.retention.max_age_seconds
        SET to_delete = messages WHERE ts < threshold
    
    IF config.retention.type == "count"
        SET to_delete = messages EXCEPT last config.retention.max_count
    
    FOR EACH message IN to_delete
        DELETE message FROM Telegram
```

### 11.3 Service Topics Cleanup

Periodically clean `__consumer_state` and `__consumer_offsets` to prevent unbounded growth:

```
CLEANUP_SERVICE_TOPICS (runs periodically):
    // Keep only last N state messages
    READ all messages FROM __consumer_state topic
    DELETE all EXCEPT last 100 messages
    
    // Keep only last N offset commits
    READ all messages FROM __consumer_offsets topic
    DELETE all EXCEPT last 1000 messages
```

---

## 12. Error Handling

### 12.1 Producer Errors

| Error | Handling |
|-------|----------|
| Message too large | Throw error, suggest compression |
| Rate limit exceeded | Retry with exponential backoff |
| Network error | Retry with backoff |
| Bot blocked | Alert, stop producing |

### 12.2 Consumer Errors

| Error | Handling |
|-------|----------|
| Lost active status | Stop processing, enter waiting loop |
| Parse error | Log warning, skip message, continue |
| Network error | Retry with backoff |
| FloodWait (MTProto) | Wait specified time, retry |

### 12.3 Idempotency

At-least-once semantics means messages may be processed more than once. Consumer applications must be idempotent:

- Use `envelope.id` to deduplicate
- Design operations to be safely repeatable

---

## 13. Security Considerations

### 13.1 Access Control

- Telegram supergroup privacy settings control who can read/write
- Bot must be added to group with appropriate permissions
- MTProto userbot must have access to group

### 13.2 Data Privacy

- Messages stored on Telegram servers
- Consider encryption for sensitive payloads
- Telegram's privacy policy applies

### 13.3 Rate Limiting

- Bot API: ~30 msg/sec per group
- MTProto: ~30 req/sec, adaptive FloodWait
- Design for these limits

---

## 14. Future Extensions

### 14.1 Partitions (not in v1.0)

Multiple forum topics as partitions within one supergroup:
- `messages_0`, `messages_1`, `messages_2`...
- Consumer groups with partition assignment
- Horizontal scaling beyond 30 msg/sec

### 14.2 Consumer Groups (not in v1.0)

Multiple consumers in a group, each processing subset of messages:
- Partition-based assignment
- Rebalancing on consumer join/leave

### 14.3 Exactly-Once Semantics (not in v1.0)

Transactional produce and consume:
- Idempotent producer
- Transactional offset commits

---

## Appendix A: Telegram API Reference

### A.1 Bot API (Producer)

| Method | Usage |
|--------|-------|
| `sendMessage` | Send envelope to topic |
| `getMe` | Get bot info for producer_id |

### A.2 MTProto (Consumer)

| Method | Usage |
|--------|-------|
| `messages.getHistory` | Read messages from offset |
| `iter_messages` | Iterate messages with filters |

### A.3 MTProto (Admin)

| Method | Usage |
|--------|-------|
| `channels.createForumTopic` | Create new forum topic |
| `messages.deleteMessages` | Delete messages for retention |
| `channels.editForumTopic` | Modify topic settings |

---

## Appendix B: Implementation Checklist

### B.1 Infrastructure Setup

- [ ] Create Telegram Supergroup
- [ ] Enable Forum mode
- [ ] Create forum topics: `messages`, `__meta`, `__consumer_state`, `__consumer_offsets`, `__producer_registry`
- [ ] Initialize `__meta` with configuration
- [ ] Initialize `__consumer_state` with initial state: `{prev_msg_id: 0, active_consumer: null, waiting_queue: []}`
- [ ] Add producer bot to group
- [ ] Configure MTProto access for consumer

### B.2 Producer Implementation

- [ ] Envelope serialization
- [ ] gzip+base64 encoding
- [ ] Message size validation
- [ ] Registration (if required)
- [ ] Heartbeat (if required)

### B.3 Consumer Implementation

- [ ] MTProto connection management
- [ ] State reading (get latest message from topic)
- [ ] State writing with prev_msg_id
- [ ] Subscription with confirmation delay
- [ ] Heartbeat background task
- [ ] Message polling and parsing
- [ ] Offset committing
- [ ] Waiting queue management
- [ ] Conflict detection and resolution

### B.4 Admin Implementation

- [ ] Topic creation
- [ ] Retention job for messages
- [ ] Cleanup job for service topics
- [ ] Monitoring and alerting

---

## Appendix C: State Transition Diagram

```
┌─────────────────────────────────────────────────────────────────┐
│                    Consumer State Machine                       │
├─────────────────────────────────────────────────────────────────┤
│                                                                 │
│                      ┌──────────┐                               │
│                      │          │                               │
│                      │  INIT    │                               │
│                      │          │                               │
│                      └────┬─────┘                               │
│                           │                                     │
│                           │ connect()                           │
│                           ▼                                     │
│                      ┌──────────┐                               │
│                      │          │                               │
│                      │CONNECTED │                               │
│                      │          │                               │
│                      └────┬─────┘                               │
│                           │                                     │
│                           │ subscribe()                         │
│                           ▼                                     │
│              ┌────────────────────────────┐                     │
│              │                            │                     │
│              │  slot free?                │                     │
│              │                            │                     │
│              └─────┬──────────────┬───────┘                     │
│                    │              │                             │
│               yes  │              │ no                          │
│                    ▼              ▼                             │
│             ┌──────────┐   ┌───────────┐                        │
│             │          │   │           │                        │
│             │ CLAIMING │   │ WAITING   │◄─────────────┐         │
│             │          │   │           │              │         │
│             └────┬─────┘   └─────┬─────┘              │         │
│                  │               │                    │         │
│                  │ wait          │ check              │         │
│                  │ CONFIRM_DELAY │ periodically       │         │
│                  ▼               │                    │         │
│         ┌────────────────┐       │                    │         │
│         │                │       │                    │         │
│         │  confirmed?    │       │                    │         │
│         │                │       │                    │         │
│         └───┬────────┬───┘       │                    │         │
│             │        │           │                    │         │
│         yes │        │ no        │                    │         │
│             ▼        └───────────┼────────────────────┘         │
│        ┌──────────┐              │                              │
│        │          │              │                              │
│        │ ACTIVE   │◄─────────────┘                              │
│        │          │   slot freed                                │
│        └────┬─────┘                                             │
│             │                                                   │
│             │ lost status OR unsubscribe()                      │
│             ▼                                                   │
│        ┌──────────┐                                             │
│        │          │                                             │
│        │INACTIVE  │                                             │
│        │          │                                             │
│        └──────────┘                                             │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

---

## Changelog

### v0.2.0-draft (2025-01-06)

- Removed `seq` field from `__consumer_state`
- Added `prev_msg_id` for optimistic locking and conflict detection
- Added section 4 "Ordering and Conflict Resolution"
- Clarified that Telegram message_id provides global ordering
- Added service topics cleanup to retention section
- Added state transition diagram (Appendix C)
- Updated all pseudocode to use prev_msg_id

### v0.1.0-draft (2025-01-06)

- Initial draft
- Single consumer model
- At-least-once delivery semantics
- Confirm-before-consume exclusivity