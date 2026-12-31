<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# 4. Connections

> Previous: [3. Protocol core](3-protocol.md). Next: [5. Segment engine](5-segment-engine.md).

Connections, lookup, authentication and TLS are standard Pulsar, applied at the segment level
(*wire-protocol* §10). This document covers the connection layer of one loop. Each loop has its own
([2](2-architecture.md) §4.3).

## 1. Service URL

- `pulsar://host:port` and `pulsar+ssl://host:port`, with several hosts allowed (`pulsar://a:6650,b:6650`).
  The client tries the hosts in turn when a connect fails.
- Host names are resolved asynchronously, without blocking the loop. How compio does that is checked in
  milestone 0 ([2](2-architecture.md) §5). A name can have several addresses, which are tried in turn, each for the
  whole connect timeout, as in Java: one that doesn't answer doesn't hide the next.
- HTTP service URLs are not supported ([1](1-scope.md) §5).

## 2. Addresses and the pool

A connection has a **logical address**, the broker it talks to, and a **physical address**, the host it
connects to. They are the same unless the lookup answered `proxy_through_service_url`. In that case the
client connects to the service URL and sets `CommandConnect.proxy_to_broker_url` to the logical address,
which is how a Pulsar proxy knows where to forward.

A Pulsar proxy answers lookups this way. So does a standalone broker whose advertised address is a loopback
address (`TopicLookupBase.shouldRedirectThroughServiceUrl`): the client then connects to the service URL, and the
broker ignores `proxy_to_broker_url`.

The pool is keyed by (logical, physical), with one connection per key by default, as in the Java client
(`connectionsPerBroker = 1`). The client never resolves or connects to a logical address it got this way, and
TLS verifies the physical host.

## 3. Lookup and topic resolution

| What | How |
|---|---|
| Open a layout watch for a topic | A standard `CommandLookupTopic` on the topic name, then `CommandScalableTopicLookup` on the resulting connection, as the Java client does (`DagWatchClient`). |
| Connect a per-segment producer, consumer or reader | A standard `CommandLookupTopic` on the segment topic (`segment://…`, or the wrapped `persistent://` name of a legacy segment), then connect to the result. This is what the Java client does, and it works behind a Pulsar proxy. *wire-protocol* §5 says to use `segment_brokers` instead ([spec gap 3](../DESIGN.md#spec-gaps-to-raise-upstream)). |
| Reach the controller (Stream and grouped Checkpoint consumers) | `controller_broker_url` from the layout, connected directly. Behind a proxy, connect to any broker through the proxy instead. If the layout has no controller URL yet, use the service URL. Both fallbacks follow the Java client (`ScalableConsumerClient`, [spec gap 4](../DESIGN.md#spec-gaps-to-raise-upstream)). |
| Find a transaction coordinator | The TC assignment watch when the broker advertises `supports_tc_metadata_discovery`, standard lookup otherwise (*wire-protocol* §8.1). Later phase. |

A lookup is tried again with backoff, at the next host of the service URL, while it fails with what can pass, as Java
has it (`PulsarClientException.isRetriableError`): a connection that fails, a broker that isn't ready, is too busy or
can't read its metadata. So are the requests for a topic's partitions and for a namespace's topics, which the classic
API makes. The operation timeout ends them all, with a last try 100 to 500 ms before, where Java's comes as the time is
up; the failure names the last one. A request for a schema is tried again only after a connection fails, or while the
broker isn't ready or is too busy, since messages wait for it.

A broker that answers `ServiceNotReady` isn't asked again over the same connection, since the next one can reach another
broker, behind a load balancer or a proxy. The producers and consumers on the first one stay there, where Java closes
it, and it closes with the last of them. Java also moves on after 50 lookups that a broker was too busy for, or didn't
answer, within a minute; here they stay on the connection.

Lookup follows redirects, carrying the `authoritative` flag, for up to 20 hops (Java's `maxLookupRedirects`).
After that it fails with a typed error. Every connection checks `supports_scalable_topics` before it carries a
scalable-topic command (C15, [3](3-protocol.md)).

## 4. Reconnection

A connection that drops fails its in-flight requests with a retryable error, and tells the objects that use
it: producers, consumers, layout watches, assignment sessions. Each object re-establishes itself (lookup,
connect, re-register) with its own exponential backoff and jitter, and the application never sees it unless
the operation's deadline passes (*error-model* §3, *client-behavior* §9). What concerns one object alone, such as a
topic that the broker unloads or a send that it refuses, leaves the connection to the others.

Two refusals of a connection would come again: a client certificate that the broker doesn't take (§5), and
`NotAllowedError`, from a broker that has as many connections as it takes. As in Java, a lookup fails with them at once,
and so does a first registration. With several hosts in the service URL, a lookup asks the others first, and fails once
each has refused it in turn; Java's fails, and the next one starts at the next host. A producer or a consumer that comes
back keeps trying, as after any lost connection.

Concurrent reconnects to the same address share one connect attempt: the pool hands every waiter the same
pending connection (*client-behavior* §9, coalescing).

Deadlines:

| Timeout | Default | Covers |
|---|---|---|
| Connect | 10 s | TCP connect, TLS handshake, `CONNECT`/`CONNECTED`; for each address of the host. |
| Operation | 30 s | Each request/response: lookup, producer and subscribe registration, schema. And a lookup, or a first registration, with its retries. |
| Keepalive | 30 s | Ping/pong. A connection that misses a pong is closed and reconnected. Zero turns it off. |

The defaults match the Java client's, so mixed deployments behave alike.

A client that closes doesn't wait for what is still to come, such as a create that looks its topic up, or connects: that
fails with `AlreadyClosed`, and its connection ends. What the broker is registering is closed there, all at once, and
the close waits for the answers, as for any other producer or consumer, so that a name or a subscription is free once it
returns.

## 5. TLS

- rustls, through `compio-tls`.
- Trust: the platform's roots, a configured CA bundle, or both. Hostname verification is on by default and
  can be turned off only explicitly, as in other Pulsar clients: `TlsPolicy::enable_hostname_verification`, or
  `allow_insecure_connection`, which accepts any certificate.
- mTLS: a client certificate and key, from the `TlsPolicy` with any authentication, or from the mTLS
  authentication method (§6), which wins if both are set, as in Java.
- A connection that fails says why, such as the broker's certificate that isn't trusted. A broker that refuses the
  client's certificate, or misses it, does so with a TLS alert, during the handshake or, in TLS 1.3, just after it. The
  seven alerts about a certificate fail with `InvalidConfiguration`, without a retry, as on Java's master. After any
  other, the client tries again: that is also what brokers answer to a certificate of a CA that they don't trust, with
  `internal_error`.
- The rustls crypto provider (`aws-lc-rs`, which needs a C toolchain, or `ring`, which cross-compiles more
  easily) is an open question (§7).

## 6. Authentication

An authentication provider supplies the `CONNECT` auth data, and answers `CommandAuthChallenge` when the
broker refreshes credentials (`supports_auth_refresh`). Providers are `Send + Sync` and shared by all loops,
and a provider call is async so that it can fetch a token.

| Method | When |
|---|---|
| Token, static or from a callback | First |
| mTLS | First |
| OAuth2 client credentials | Next. It needs an HTTPS client on compio ([`cyper`](https://github.com/compio-rs/cyper) is 0.x), or a minimal token POST written on `compio-tls`. |
| Kerberos, Athenz, SASL | Not planned ([1](1-scope.md) §5) |

## 7. Open questions

1. **rustls crypto provider:** `aws-lc-rs` or `ring` by default. Leaning: `ring`, which milestone 1 uses.
2. **OAuth2 transport:** `cyper`, or a minimal HTTP/1.1 POST for the token endpoint only.
3. **SNI-based proxy routing** (`proxyServiceUrl` with SNI in the Java client): needed early, or later?
