/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.BatcherBuilder;
import org.apache.pulsar.client.api.CompressionType;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.HashingScheme;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.ProducerBuilder;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Reader;
import org.apache.pulsar.client.api.ReaderBuilder;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TypedMessageBuilder;

/**
 * The Java v4 client's side of the classic crate's integration tests, run in the broker container with the broker's
 * own client. Strings and bytes pass in hex both ways, keys included, so that any of them pass a command line.
 *
 * <ul>
 * <li>{@code consume <topic> <count>}: reads {@code count} messages of {@code topic} from its start, on a subscription
 * of its own. Prints {@code subscribed} once subscribed, then for each message
 * {@code message <id> <id-text> <topic> <key> <value> <event-time> <sequence-id> <producer> <properties>}: the id's
 * bytes and {@code toString}, {@code -} for no key, and the properties as {@code name=value} pairs, joined by commas,
 * or {@code -}. Fails if a message takes over 30 seconds.</li>
 * <li>{@code read <topic> <start>...}: a reader of {@code topic} from each start, one after the other. A start is an
 * id's bytes, then {@code +} for a reader that starts at that message, not after it. Prints {@code reader} for each,
 * then each message it reads as {@code consume} does, for as long as it has one available.</li>
 * <li>{@code records <topic> <count>}: publishes {@code count} records with an Avro schema, whose only field,
 * {@code message}, is {@code java-<i>} in the {@code i}th.</li>
 * <li>{@code route <topic> <hashing-scheme> <key>...}: publishes a message for each key, without batching, with a
 * producer that hashes keys with {@code hashing-scheme}. Prints {@code routed <key> <id> <id-text>} for each: the
 * text, {@code ledger:entry:partition}, names the partition.</li>
 * <li>{@code ids <id>...}: restores each id from its bytes. Prints {@code id <id> <bytes> <id-text>} for each, with the
 * restored id's bytes.</li>
 * <li>{@code produce <topic> <count> [<option>...]}: publishes {@code count} messages, the {@code i}th
 * {@code java-<i>}, with the property {@code index=<i>} and the event time {@code 1700000000000 + i}. Prints
 * {@code produced <id> <id-text>} for each, in order. Options: {@code keys=<n>}, the key {@code key-<i % n>};
 * {@code ordering-keys}, which makes those keys ordering keys instead; {@code batch=<n>}, batches of up to {@code n}
 * messages, else none; {@code key-based}, batches of one key each; {@code delay=<ms>}, each delivered that much later;
 * {@code hours-ago=<h>,...}, published that many hours ago, as many messages for each, in order;
 * {@code compression=<type>}, as {@code CompressionType} names it.</li>
 * <li>{@code subscribe <topic> <subscription> <type> <name> <stop-file> [<option>...]}: a consumer named {@code name}
 * of {@code subscription}, of the type {@code SubscriptionType} names, from the earliest message. Prints
 * {@code subscribed} once subscribed, then each message it receives as {@code consume} does, and acknowledges it,
 * until {@code stop-file} exists; then it closes. Options: {@code queue=<n>}, its receiver queue;
 * {@code priority=<n>}, its priority level; {@code no-ack}, which leaves the messages unacknowledged.</li>
 * </ul>
 *
 * <p>Prints {@code done} at the end, or the error and {@code failed}.
 */
public final class ClassicTool {
    private static final HexFormat HEX = HexFormat.of();

    public static void main(String[] args) {
        try {
            switch (args[0]) {
                case "consume" -> consume(args[1], Integer.parseInt(args[2]));
                case "read" -> read(args[1], Arrays.copyOfRange(args, 2, args.length));
                case "records" -> records(args[1], Integer.parseInt(args[2]));
                case "route" -> route(args[1], HashingScheme.valueOf(args[2]), Arrays.copyOfRange(args, 3, args.length));
                case "ids" -> ids(Arrays.copyOfRange(args, 1, args.length));
                case "produce" -> produce(args[1], Integer.parseInt(args[2]), Arrays.copyOfRange(args, 3, args.length));
                case "subscribe" -> subscribe(args[1], args[2], SubscriptionType.valueOf(args[3]), args[4], args[5],
                        Arrays.copyOfRange(args, 6, args.length));
                default -> throw new IllegalArgumentException("no command " + args[0]);
            }
            System.out.println("done");
            System.exit(0);
        } catch (Throwable e) {
            e.printStackTrace(System.out);
            System.out.println("failed");
            System.exit(1);
        }
    }

    private static PulsarClient client() throws Exception {
        return PulsarClient.builder().serviceUrl("pulsar://localhost:26660").build();
    }

    private static void consume(String topic, int count) throws Exception {
        try (PulsarClient client = client();
             Consumer<byte[]> consumer = client.newConsumer(Schema.BYTES)
                     .topic(topic)
                     .subscriptionName("it-" + System.nanoTime())
                     .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                     .subscribe()) {
            System.out.println("subscribed");
            System.out.flush();
            for (int i = 0; i < count; i++) {
                Message<byte[]> message = consumer.receive(30, TimeUnit.SECONDS);
                if (message == null) {
                    throw new IllegalStateException("read " + i + " of " + count + " messages");
                }
                print(message);
            }
        }
    }

    private static void read(String topic, String[] starts) throws Exception {
        try (PulsarClient client = client()) {
            for (String start : starts) {
                boolean inclusive = start.endsWith("+");
                String id = inclusive ? start.substring(0, start.length() - 1) : start;
                ReaderBuilder<byte[]> builder = client.newReader(Schema.BYTES)
                        .topic(topic)
                        .startMessageId(MessageId.fromByteArray(HEX.parseHex(id)));
                if (inclusive) {
                    builder.startMessageIdInclusive();
                }
                try (Reader<byte[]> reader = builder.create()) {
                    System.out.println("reader");
                    while (reader.hasMessageAvailable()) {
                        Message<byte[]> message = reader.readNext(30, TimeUnit.SECONDS);
                        if (message == null) {
                            throw new IllegalStateException("no message from " + start + ", though one is available");
                        }
                        print(message);
                    }
                }
            }
        }
    }

    /** The records that {@code records} publishes. */
    public static final class Pojo {
        public String message;
    }

    private static void records(String topic, int count) throws Exception {
        try (PulsarClient client = client();
             Producer<Pojo> producer = client.newProducer(Schema.AVRO(Pojo.class)).topic(topic).create()) {
            for (int i = 0; i < count; i++) {
                Pojo record = new Pojo();
                record.message = "java-" + i;
                producer.send(record);
            }
        }
    }

    /**
     * Prints {@code message <id> <id-text> <topic> <key> <value> <event-time> <sequence-id> <producer> <properties>}.
     */
    private static void print(Message<byte[]> message) {
        StringJoiner properties = new StringJoiner(",");
        new TreeMap<>(message.getProperties()).forEach((name, value) -> properties.add(hex(name) + "=" + hex(value)));
        System.out.println(String.join(" ",
                "message",
                HEX.formatHex(message.getMessageId().toByteArray()),
                message.getMessageId().toString(),
                message.getTopicName(),
                message.hasKey() ? hex(message.getKey()) : "-",
                HEX.formatHex(message.getData()),
                Long.toString(message.getEventTime()),
                Long.toString(message.getSequenceId()),
                hex(message.getProducerName()),
                properties.length() == 0 ? "-" : properties.toString()));
        System.out.flush();
    }

    private static void route(String topic, HashingScheme scheme, String[] keys) throws Exception {
        try (PulsarClient client = client();
             Producer<byte[]> producer = client.newProducer(Schema.BYTES)
                     .topic(topic)
                     .hashingScheme(scheme)
                     .enableBatching(false)
                     .create()) {
            for (String key : keys) {
                String text = new String(HEX.parseHex(key), StandardCharsets.UTF_8);
                MessageId id = producer.newMessage().key(text).value(("java-" + text).getBytes(StandardCharsets.UTF_8)).send();
                System.out.println(String.join(" ", "routed", key, HEX.formatHex(id.toByteArray()), id.toString()));
            }
        }
    }

    private static void produce(String topic, int count, String[] options) throws Exception {
        int keys = 0;
        boolean orderingKeys = false;
        int batch = 0;
        boolean keyBased = false;
        long delay = 0;
        long[] hoursAgo = {};
        CompressionType compression = CompressionType.NONE;
        for (String option : options) {
            String[] nameValue = option.split("=", 2);
            switch (nameValue[0]) {
                case "keys" -> keys = Integer.parseInt(nameValue[1]);
                case "ordering-keys" -> orderingKeys = true;
                case "batch" -> batch = Integer.parseInt(nameValue[1]);
                case "key-based" -> keyBased = true;
                case "delay" -> delay = Long.parseLong(nameValue[1]);
                case "hours-ago" ->
                        hoursAgo = Arrays.stream(nameValue[1].split(",")).mapToLong(Long::parseLong).toArray();
                case "compression" -> compression = CompressionType.valueOf(nameValue[1]);
                default -> throw new IllegalArgumentException("no option " + option);
            }
        }
        try (PulsarClient client = client()) {
            ProducerBuilder<byte[]> builder = client.newProducer(Schema.BYTES)
                    .topic(topic)
                    .compressionType(compression)
                    .enableBatching(batch > 0)
                    .batchingMaxMessages(Math.max(batch, 1))
                    // A batch goes once it is full, or at the flush.
                    .batchingMaxPublishDelay(1, TimeUnit.HOURS);
            if (keyBased) {
                builder.batcherBuilder(BatcherBuilder.KEY_BASED);
            }
            try (Producer<byte[]> producer = builder.create()) {
                List<CompletableFuture<MessageId>> sent = new ArrayList<>();
                for (int i = 0; i < count; i++) {
                    TypedMessageBuilder<byte[]> message = producer.newMessage()
                            .value(("java-" + i).getBytes(StandardCharsets.UTF_8))
                            .property("index", Integer.toString(i))
                            .eventTime(1_700_000_000_000L + i);
                    if (keys > 0) {
                        String key = "key-" + (i % keys);
                        if (orderingKeys) {
                            message.orderingKey(key.getBytes(StandardCharsets.UTF_8));
                        } else {
                            message.key(key);
                        }
                    }
                    if (delay > 0) {
                        message.deliverAfter(delay, TimeUnit.MILLISECONDS);
                    }
                    if (hoursAgo.length > 0) {
                        long hours = hoursAgo[i * hoursAgo.length / count];
                        publishedAt(message, producer, System.currentTimeMillis() - TimeUnit.HOURS.toMillis(hours));
                    }
                    sent.add(message.sendAsync());
                }
                producer.flush();
                for (CompletableFuture<MessageId> receipt : sent) {
                    MessageId id = receipt.get();
                    System.out.println(String.join(" ", "produced", HEX.formatHex(id.toByteArray()), id.toString()));
                }
            }
        }
    }

    /**
     * Has {@code message} published at {@code time}, as Java's own tests do: a producer keeps the publish time of a
     * message replicated from another cluster, which only the implementation of its builder can set.
     */
    private static void publishedAt(TypedMessageBuilder<?> message, Producer<?> producer, long time) throws Exception {
        Object metadata = message.getClass().getMethod("getMetadataBuilder").invoke(message);
        Class<?> type = metadata.getClass();
        type.getMethod("setPublishTime", long.class).invoke(metadata, time);
        type.getMethod("setProducerName", String.class).invoke(metadata, producer.getProducerName());
        type.getMethod("setReplicatedFrom", String.class).invoke(metadata, "elsewhere");
    }

    private static void subscribe(String topic, String subscription, SubscriptionType type, String name, String stop,
                                  String[] options) throws Exception {
        int queue = 1000;
        int priority = 0;
        boolean acknowledge = true;
        for (String option : options) {
            String[] nameValue = option.split("=", 2);
            switch (nameValue[0]) {
                case "queue" -> queue = Integer.parseInt(nameValue[1]);
                case "priority" -> priority = Integer.parseInt(nameValue[1]);
                case "no-ack" -> acknowledge = false;
                default -> throw new IllegalArgumentException("no option " + option);
            }
        }
        try (PulsarClient client = client();
             Consumer<byte[]> consumer = client.newConsumer(Schema.BYTES)
                     .topic(topic)
                     .subscriptionName(subscription)
                     .subscriptionType(type)
                     .consumerName(name)
                     .receiverQueueSize(queue)
                     .priorityLevel(priority)
                     .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                     .subscribe()) {
            System.out.println("subscribed");
            System.out.flush();
            while (!Files.exists(Path.of(stop))) {
                Message<byte[]> message = consumer.receive(100, TimeUnit.MILLISECONDS);
                if (message != null) {
                    print(message);
                    if (acknowledge) {
                        consumer.acknowledge(message);
                    }
                }
            }
        }
    }

    private static void ids(String[] ids) throws Exception {
        for (String bytes : ids) {
            MessageId id = MessageId.fromByteArray(HEX.parseHex(bytes));
            System.out.println(String.join(" ", "id", bytes, HEX.formatHex(id.toByteArray()), id.toString()));
        }
    }

    private static String hex(String text) {
        return HEX.formatHex(text.getBytes(StandardCharsets.UTF_8));
    }
}
