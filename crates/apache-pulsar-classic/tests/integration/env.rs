// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! The environment: a Pulsar standalone broker in Docker, of the image `PULSAR_IMAGE` names, `apachepulsar/pulsar:5.0.1`
//! by default, and the Java v4 client of its image, which `ClassicTool.java` drives.
//!
//! The host port is fixed because the broker advertises it in its lookup answers, so only one environment runs on a
//! host at a time. It isn't `apache-pulsar`'s, so both crates' integration tests can run at once.

use std::collections::BTreeMap;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use base64::Engine;
use testcontainers::core::{CmdWaitFor, ExecCommand, IntoContainerPort, Mount};
use testcontainers::runners::SyncRunner;
use testcontainers::{Container, GenericImage, ImageExt};

const DEFAULT_IMAGE: &str = "apachepulsar/pulsar:5.0.1";
/// A JDK, to compile the Java tool: the 5.0 broker image has a Java runtime only.
const JDK_IMAGE: (&str, &str) = ("eclipse-temurin", "21-jdk-alpine");
const BROKER: &str = "apr-classic-it-broker";
const PORT: u16 = 26660;
const STARTUP_TIMEOUT: Duration = Duration::from_secs(180);
/// The Java tool, against the broker image's client: `/pulsar/lib`.
const JAVA: [&str; 5] = ["java", "-Xmx128m", "-cp", "/pulsar/lib/*:/tmp/classic-tool.jar", "ClassicTool"];

/// The broker's URL, from the host and from its container alike.
pub const BROKER_URL: &str = "pulsar://localhost:26660";

pub struct Env {
    broker: Container<GenericImage>,
    /// Set once the Java tool is in the broker container.
    java_tool: OnceLock<()>,
    /// The broker's settings, once asked for.
    config: OnceLock<BTreeMap<String, String>>,
}

impl Env {
    /// Starts the broker, and returns once it serves `public/default`, which the tests use.
    pub fn start() -> Env {
        let image = std::env::var("PULSAR_IMAGE").unwrap_or_else(|_| DEFAULT_IMAGE.to_string());
        let (name, tag) = image.rsplit_once(':').filter(|(_, tag)| !tag.contains('/')).unwrap_or((&image, "latest"));
        // The broker serves the binary protocol on the port the host reaches it on, and advertises it on localhost:
        // a lookup answers `BROKER_URL`. The leading newline ends 4.0's `standalone.conf`, which has none.
        let config = format!("\nadvertisedAddress=localhost\nbrokerServicePort={PORT}\n");
        let request = GenericImage::new(name, tag)
            .with_container_name(BROKER)
            .with_mapped_port(PORT, PORT.tcp())
            .with_copy_to("/it/broker.conf", config.into_bytes())
            // In memory: the broker syncs each write of its metadata to disk, and the tests create hundreds of topics,
            // of several writes each. A subscribe that waits behind them can take longer than its timeout.
            .with_mount(Mount::tmpfs_mount("/pulsar/data"))
            // Those topics fill a heap of 256 MB, and the broker's threads then wait for memory.
            .with_env_var("PULSAR_MEM", "-Xms256m -Xmx1g -XX:MaxDirectMemorySize=256m")
            .with_startup_timeout(STARTUP_TIMEOUT)
            .with_cmd([
                "bash",
                "-c",
                "cat /it/broker.conf >> conf/standalone.conf && \
                 exec bin/pulsar standalone --no-functions-worker --no-stream-storage",
            ]);
        let broker = request.start().unwrap_or_else(|error| {
            panic!(
                "starting {image} failed: {error}\n(Docker must be running; a container left from an aborted run is \
                 removed with `docker rm -f {BROKER}`)"
            )
        });
        let env = Env { broker, java_tool: OnceLock::new(), config: OnceLock::new() };
        // Standalone creates public/default once the broker is up. Brokers 4.0 and 5.0 log it differently, so the
        // admin API is asked.
        let deadline = Instant::now() + STARTUP_TIMEOUT;
        let created = "curl -sf http://localhost:8080/admin/v2/namespaces/public | grep -q public/default";
        while env.run(&["bash", "-c", created]).0 != Some(0) {
            if Instant::now() > deadline {
                env.print_logs();
                panic!("{image} did not create public/default in {STARTUP_TIMEOUT:?}");
            }
            std::thread::sleep(Duration::from_millis(500));
        }
        env
    }

    /// Runs `pulsar-admin` in the broker container, and returns what it printed.
    pub fn admin(&self, args: &[&str]) -> String {
        self.exec(&[&["bin/pulsar-admin"], args].concat())
    }

    /// The stats of a topic that isn't partitioned, as `pulsar-admin topics stats` prints them.
    pub fn stats(&self, topic: &str) -> serde_json::Value {
        self.topic_admin(topic, "stats")
    }

    /// The internal stats of a topic that isn't partitioned, as `pulsar-admin topics stats-internal` prints them.
    pub fn internal_stats(&self, topic: &str) -> serde_json::Value {
        self.topic_admin(topic, "internalStats")
    }

    /// What the broker's admin API answers for `topic`, a full name, at `what`. The tests read stats often, while
    /// others run, and `curl` answers in a few milliseconds where `pulsar-admin` starts a JVM.
    fn topic_admin(&self, topic: &str, what: &str) -> serde_json::Value {
        let url = format!("http://localhost:8080/admin/v2/{}/{what}", topic.replacen("://", "/", 1));
        serde_json::from_str(&self.exec(&["curl", "-sSf", &url])).unwrap_or_else(|e| panic!("{url}: {e}"))
    }

    /// Unloads a topic, as `pulsar-admin topics unload` does: the broker closes it, and the clients come back to it.
    pub fn unload(&self, topic: &str) {
        let url = format!("http://localhost:8080/admin/v2/{}/unload", topic.replacen("://", "/", 1));
        self.exec(&["curl", "-sSf", "-X", "PUT", &url]);
    }

    /// Creates the namespace `name`, given as `tenant/namespace`.
    pub fn create_namespace(&self, name: &str) {
        self.exec(&["curl", "-sSf", "-X", "PUT", &format!("http://localhost:8080/admin/v2/namespaces/{name}")]);
    }

    /// Has the broker take only producers that encrypt their messages in a namespace, as `pulsar-admin namespaces
    /// set-encryption-required` does, or any producer again. It closes the others that are there, and refuses them.
    pub fn require_encryption(&self, namespace: &str, required: bool) {
        let url = format!("http://localhost:8080/admin/v2/namespaces/{namespace}/encryptionRequired");
        let json = "Content-Type: application/json";
        self.exec(&["curl", "-sSf", "-X", "POST", "-H", json, "-d", &required.to_string(), &url]);
    }

    /// Has the broker drop the ledgers of `topic` whose messages no durable subscription has left to acknowledge, as
    /// `pulsar-admin topics trim-topic` does: every message, after an unload, which starts a new ledger. The broker
    /// does the same by itself every two minutes.
    pub fn trim(&self, topic: &str) {
        let url = format!("http://localhost:8080/admin/v2/{}/trim", topic.replacen("://", "/", 1));
        self.exec(&["curl", "-sSf", "-X", "POST", &url]);
    }

    /// Compacts `topic`, and returns once the broker has: `pulsar-admin topics compact`, then `compaction-status`,
    /// which waits while the compaction runs, and fails if it did.
    pub fn compact(&self, topic: &str) {
        self.admin(&["topics", "compact", topic]);
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let status = self.admin(&["topics", "compaction-status", "-w", topic]);
            if status.contains("Compaction was a success") {
                return;
            }
            assert!(Instant::now() < deadline, "{topic} wasn't compacted: {status}");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    /// A setting of the broker as it runs, from `pulsar-admin brokers get-runtime-config`, which prints a line of
    /// `name    value` for each.
    pub fn config(&self, name: &str) -> &str {
        let config = self.config.get_or_init(|| {
            let printed = self.admin(&["brokers", "get-runtime-config"]);
            let settings = printed.lines().filter_map(|line| line.split_once("    "));
            settings.map(|(name, value)| (name.to_string(), value.to_string())).collect()
        });
        config.get(name).map(String::as_str).unwrap_or_else(|| panic!("the broker has no setting {name}"))
    }

    /// Whether the broker keeps the acks of the messages of a batch one by one, as 5.0 does by default and 4.0
    /// doesn't: its `acknowledgmentAtBatchIndexLevelEnabled`.
    pub fn acks_batch_indexes(&self) -> bool {
        self.config("acknowledgmentAtBatchIndexLevelEnabled") == "true"
    }

    /// Reads `count` messages of `topic` from its start with a Java v4 consumer, and returns them in the order it read
    /// them.
    pub fn consume(&self, topic: &str, count: usize) -> Vec<Read> {
        self.java(&["consume", topic, &count.to_string()]).lines().filter_map(Read::parse).collect()
    }

    /// What a Java v4 reader of `topic` reads from each of `starts`, an id's bytes and whether the reader starts at
    /// that message, not after it, for as long as it has a message available.
    pub fn readers(&self, topic: &str, starts: &[(Vec<u8>, bool)]) -> Vec<Vec<Read>> {
        let starts = starts.iter().map(|(id, inclusive)| hex(id) + if *inclusive { "+" } else { "" });
        let args: Vec<String> = ["read".into(), topic.into()].into_iter().chain(starts).collect();
        let printed = self.java(&args.iter().map(String::as_str).collect::<Vec<_>>());
        let readers = printed.split("reader\n").skip(1);
        readers.map(|read| read.lines().filter_map(Read::parse).collect()).collect()
    }

    /// Publishes `count` records to `topic` with a Java v4 producer with an Avro schema. The only field, `message`, is
    /// `java-<i>` in the `i`th of them.
    pub fn produce_records(&self, topic: &str, count: usize) {
        self.java(&["records", topic, &count.to_string()]);
    }

    /// Starts a Java v4 consumer in the background, which reads `count` messages of `topic` as [`Env::consume`] does,
    /// and returns once it has subscribed.
    pub fn consume_later(&self, topic: &str, count: usize) -> Background {
        self.java_later(vec!["consume", topic, &count.to_string()], None)
    }

    /// Starts a Java v4 consumer named `name` of `subscription` of `topic`, of the `kind` that Java's
    /// `SubscriptionType` names, with `options` as `ClassicTool.java` describes them, and returns once it has
    /// subscribed. It acknowledges each message it receives, until [`Env::stop`] stops it.
    pub fn subscribe_later(
        &self,
        topic: &str,
        subscription: &str,
        kind: &str,
        name: &str,
        options: &[&str],
    ) -> Background {
        let stop = format!("/tmp/stop-{}", next_background());
        let args = ["subscribe", topic, subscription, kind, name, &stop].into_iter().chain(options.iter().copied());
        self.java_later(args.collect(), Some(stop.clone()))
    }

    /// What a Java consumer from [`Env::subscribe_later`] has received so far.
    pub fn received(&self, consumer: &Background) -> Vec<Read> {
        self.exec(&["cat", &consumer.log]).lines().filter_map(Read::parse).collect()
    }

    /// Stops a Java consumer from [`Env::subscribe_later`], which closes, and returns all it received.
    pub fn stop(&self, consumer: Background) -> Vec<Read> {
        self.exec(&["touch", consumer.stop.as_deref().expect("a consumer that stops")]);
        self.read(consumer)
    }

    /// Waits for a consumer from [`Env::consume_later`] to read its messages, and returns them.
    pub fn read(&self, consumer: Background) -> Vec<Read> {
        self.wait_for(&consumer, "done").lines().filter_map(Read::parse).collect()
    }

    /// Publishes `count` messages to `topic` with a Java v4 producer with `options`, as `ClassicTool.java` describes
    /// them: the `i`th is `java-<i>`, with the property `index=<i>` and the event time `1_700_000_000_000 + i`. Returns
    /// their ids, in order.
    pub fn produce(&self, topic: &str, count: usize, options: &[&str]) -> Vec<Produced> {
        let count = count.to_string();
        let args: Vec<&str> = ["produce", topic, &count].into_iter().chain(options.iter().copied()).collect();
        self.java(&args).lines().filter_map(Produced::parse).collect()
    }

    /// Publishes a message for each of `keys` to `topic` with a Java v4 producer whose keys hash with `scheme`, as
    /// Java's `HashingScheme` names it, and returns where the producer sent each.
    pub fn route(&self, topic: &str, scheme: &str, keys: &[String]) -> Vec<Routed> {
        let keys: Vec<String> = keys.iter().map(|key| hex(key.as_bytes())).collect();
        let args: Vec<&str> = ["route", topic, scheme].into_iter().chain(keys.iter().map(String::as_str)).collect();
        self.java(&args).lines().filter_map(Routed::parse).collect()
    }

    /// Restores each of `ids` from its bytes with the Java client, and returns the restored id's bytes and text.
    pub fn ids(&self, ids: &[Vec<u8>]) -> Vec<(Vec<u8>, String)> {
        let ids: Vec<String> = ids.iter().map(|id| hex(id)).collect();
        let args: Vec<&str> = ["ids"].into_iter().chain(ids.iter().map(String::as_str)).collect();
        let output = self.java(&args);
        let restored = output.lines().filter_map(|line| line.strip_prefix("id ")).map(|line| {
            let [_, bytes, text] = line.split(' ').collect::<Vec<_>>()[..] else { panic!("not an id: {line}") };
            (unhex(bytes), text.to_string())
        });
        restored.collect()
    }

    /// Starts the Java tool with `args` in the background, and returns once it has subscribed.
    fn java_later(&self, args: Vec<&str>, stop: Option<String>) -> Background {
        self.java_tool.get_or_init(|| self.install_java_tool());
        let log = format!("/tmp/consumer-{}.log", next_background());
        let command: Vec<String> = JAVA.iter().chain(&args).map(|a| format!("'{a}'")).collect();
        self.exec(&["bash", "-c", &format!("nohup {} > {log} 2>&1 &", command.join(" "))]);
        let background = Background { log, stop };
        self.wait_for(&background, "subscribed");
        background
    }

    /// Runs the Java tool with `args`, and returns what it printed.
    fn java(&self, args: &[&str]) -> String {
        self.java_tool.get_or_init(|| self.install_java_tool());
        let (code, stdout, stderr) = self.run(&[&JAVA[..], args].concat());
        assert_eq!(code, Some(0), "the Java tool failed, for {args:?}:\n{stdout}{stderr}");
        stdout
    }

    /// Waits for a Java tool running in the background to print `line`, for two minutes at most, and returns all it
    /// printed.
    fn wait_for(&self, background: &Background, line: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let output = self.exec(&["cat", &background.log]);
            if output.lines().any(|printed| printed == line) {
                return output;
            }
            let failed = output.lines().any(|printed| printed == "failed");
            assert!(!failed && Instant::now() < deadline, "the Java tool printed no {line}:\n{output}");
            std::thread::sleep(Duration::from_millis(250));
        }
    }

    /// Compiles the Java tool against the broker's v4 client API in a JDK container, and copies it into the broker
    /// container, as `/tmp/classic-tool.jar`.
    fn install_java_tool(&self) {
        // The API's jar is named for the broker's version.
        let api = self.exec(&["ls", "/pulsar/lib"]).lines().find_map(|jar| {
            let version = jar.strip_prefix("org.apache.pulsar-pulsar-client-api-")?;
            version.starts_with(|c: char| c.is_ascii_digit()).then(|| jar.to_string())
        });
        let api = api.expect("the broker image has the v4 client API");
        let jar = self.broker.copy_file_from(format!("/pulsar/lib/{api}"), Vec::new()).unwrap();
        let jdk = GenericImage::new(JDK_IMAGE.0, JDK_IMAGE.1)
            .with_cmd(["sleep", "600"])
            .with_copy_to(format!("/work/lib/{api}"), jar)
            .with_copy_to("/work/src/ClassicTool.java", include_bytes!("ClassicTool.java").to_vec());
        let jdk = jdk.start().unwrap_or_else(|error| panic!("starting {JDK_IMAGE:?} failed: {error}"));
        let build = "javac --release 21 -cp '/work/lib/*' -d /work/classes /work/src/ClassicTool.java \
                     && jar cf /work/classic-tool.jar -C /work/classes .";
        let mut result =
            jdk.exec(ExecCommand::new(["sh", "-c", build]).with_cmd_ready_condition(CmdWaitFor::exit())).unwrap();
        let errors = String::from_utf8_lossy(&result.stderr_to_vec().unwrap()).into_owned();
        assert_eq!(result.exit_code().unwrap(), Some(0), "building the Java tool failed:\n{errors}");
        let tool = jdk.copy_file_from("/work/classic-tool.jar", Vec::new()).unwrap();
        let tool = base64::engine::general_purpose::STANDARD.encode(tool);
        self.exec(&["bash", "-c", &format!("echo {tool} | base64 -d > /tmp/classic-tool.jar")]);
    }

    /// Runs `command` in the broker container, and returns what it printed. Panics if it fails.
    pub fn exec(&self, command: &[&str]) -> String {
        let (code, stdout, stderr) = self.run(command);
        assert_eq!(code, Some(0), "{command:?} failed:\n{stdout}\n{stderr}");
        stdout
    }

    /// Runs `command` in the broker container, and returns its exit code, and what it printed on its output and on its
    /// error output.
    fn run(&self, command: &[&str]) -> (Option<i64>, String, String) {
        let exec = ExecCommand::new(command.iter().copied()).with_cmd_ready_condition(CmdWaitFor::exit());
        let mut result = self.broker.exec(exec).unwrap_or_else(|e| panic!("{command:?}: {e}"));
        let stdout = String::from_utf8_lossy(&result.stdout_to_vec().unwrap()).into_owned();
        let stderr = String::from_utf8_lossy(&result.stderr_to_vec().unwrap()).into_owned();
        (result.exit_code().unwrap(), stdout, stderr)
    }

    /// Prints the last lines of the broker's log, for a failed run.
    pub fn print_logs(&self) {
        let logs = self.broker.stdout_to_vec().unwrap_or_default();
        let logs = String::from_utf8_lossy(&logs);
        let lines: Vec<&str> = logs.lines().collect();
        eprintln!("---- last log lines of {BROKER} ----");
        for line in &lines[lines.len().saturating_sub(200)..] {
            eprintln!("{line}");
        }
    }
}

/// A number of its own for each file of a Java tool running in the background.
fn next_background() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// A Java tool running in the background in the broker container: its output's file, and the file whose creation
/// stops it, if it stops so.
#[must_use = "wait for it with `Env::read`, or stop it with `Env::stop`"]
pub struct Background {
    log: String,
    stop: Option<String>,
}

/// A message a Java v4 consumer read.
#[derive(Debug)]
pub struct Read {
    /// Its id's bytes.
    pub id: Vec<u8>,
    /// Its id as Java prints it.
    pub id_text: String,
    /// The topic it was read from: a partition's, on a partitioned topic.
    pub topic: String,
    pub key: Option<String>,
    pub value: Vec<u8>,
    /// In milliseconds since the epoch, or 0 for none.
    pub event_time: u64,
    pub sequence_id: i64,
    pub producer: String,
    pub properties: BTreeMap<String, String>,
}

impl Read {
    /// Parses `message <id> <id-text> <topic> <key> <value> <event-time> <sequence-id> <producer> <properties>`.
    fn parse(line: &str) -> Option<Read> {
        let fields: Vec<&str> = line.strip_prefix("message ")?.split(' ').collect();
        let [id, id_text, topic, key, value, event_time, sequence_id, producer, properties] = fields[..] else {
            panic!("not a message: {line}")
        };
        let properties = properties.split(',').filter(|_| properties != "-").map(|property| {
            let (name, value) = property.split_once('=').expect("a name and a value");
            (text(name), text(value))
        });
        Some(Read {
            id: unhex(id),
            id_text: id_text.to_string(),
            topic: topic.to_string(),
            key: (key != "-").then(|| text(key)),
            value: unhex(value),
            event_time: event_time.parse().unwrap(),
            sequence_id: sequence_id.parse().unwrap(),
            producer: text(producer),
            properties: properties.collect(),
        })
    }
}

/// A message a Java v4 producer published: the id of its receipt.
#[derive(Debug)]
pub struct Produced {
    /// The id's bytes.
    pub id: Vec<u8>,
    /// The id as Java prints it.
    pub id_text: String,
}

impl Produced {
    /// Parses `produced <id> <id-text>`.
    fn parse(line: &str) -> Option<Produced> {
        let fields: Vec<&str> = line.strip_prefix("produced ")?.split(' ').collect();
        let [id, id_text] = fields[..] else { panic!("not a message produced: {line}") };
        Some(Produced { id: unhex(id), id_text: id_text.to_string() })
    }
}

/// Where a Java v4 producer sent a key: the id of its receipt.
#[derive(Debug)]
pub struct Routed {
    pub key: String,
    /// The id's bytes.
    pub id: Vec<u8>,
    /// The id as Java prints it, `ledger:entry:partition`.
    pub id_text: String,
}

impl Routed {
    /// Parses `routed <key> <id> <id-text>`.
    fn parse(line: &str) -> Option<Routed> {
        let fields: Vec<&str> = line.strip_prefix("routed ")?.split(' ').collect();
        let [key, id, id_text] = fields[..] else { panic!("not a routed key: {line}") };
        Some(Routed { key: text(key), id: unhex(id), id_text: id_text.to_string() })
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn unhex(hex: &str) -> Vec<u8> {
    let digits = |i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap_or_else(|_| panic!("not hex: {hex}"));
    (0..hex.len()).step_by(2).map(digits).collect()
}

/// The UTF-8 text in hex.
fn text(hex: &str) -> String {
    String::from_utf8(unhex(hex)).unwrap()
}
