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
import java.util.Arrays;
import java.util.HexFormat;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.HashingScheme;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;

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
 * <li>{@code route <topic> <hashing-scheme> <key>...}: publishes a message for each key, without batching, with a
 * producer that hashes keys with {@code hashing-scheme}. Prints {@code routed <key> <id> <id-text>} for each: the
 * text, {@code ledger:entry:partition}, names the partition.</li>
 * <li>{@code ids <id>...}: restores each id from its bytes. Prints {@code id <id> <bytes> <id-text>} for each, with the
 * restored id's bytes.</li>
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
                case "route" -> route(args[1], HashingScheme.valueOf(args[2]), Arrays.copyOfRange(args, 3, args.length));
                case "ids" -> ids(Arrays.copyOfRange(args, 1, args.length));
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
        }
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
