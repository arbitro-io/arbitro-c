# Changelog

All notable changes to `arbitro-c` are documented here. Format follows
[Keep a Changelog](https://keepachangelog.com/). This client versions
independently of the broker and its sibling clients — it is younger, and its
numbers do not track theirs.

## [0.4.0] — 2026-12-24

The client was compared with the hardened Rust client, fault by fault. It lost
messages, acks and replies under load, and could wait for ever. Every fault below
has a test that failed before.

### After an upgrade of a service

Old and new instances of a service work side by side, so they can be replaced one
at a time. Every instance used to leave two consumers of its own in the broker;
all instances share two now. **Delete the old ones when the last old instance is
gone and a new one has started.** The new consumer goes on where they were; without
them it starts at the front, and all requests of the last hour are handled again.

```c
char old[96];
for (int n = 1; n <= 64; n++) { // n counted from 1 in each process
    snprintf(old, sizeof(old), "_svc-%s-worker-%d", "calc", n);
    arbitro_consumer_delete(c, "_svc-calc", old); // most of them are not there
    snprintf(old, sizeof(old), "_svc-%s-reply-%d", "calc", n);
    arbitro_consumer_delete(c, "_svc-calc", old);
}
```

Replies come in below `_svc.<name>._re.`; it was `_r.`. The reply address in a
request says where, so nobody has to know.

Clients that only send requests need none of this. The streams `_svc-rq-<...>`
that they left, one for each client, can be deleted; there is one `_svc-rq` now.

### Breaking

- A `max_inflight` of 0 is `ARBITRO_DEFAULT_MAX_INFLIGHT`, 1000, with an older broker
  too; it was no limit. More is up to 65,535. The same goes for a queue and a
  service. **Upgrade the broker first:** an older one refuses it with
  `ARBITRO_ERRCODE_INVALID_CONSUMER_CONFIG` when the consumer was created without a
  limit.
- `arbitro_client_close` returns an `int`. Anything but `ARBITRO_OK` means that
  the last publishes and acks may not have arrived.
- `arbitro_stream_delete` with `keep_data` other than 0 is `ARBITRO_ERR_ARG`. It
  said ok and deleted the messages: no broker can keep them.
- `arbitro_stream_upsert` and `arbitro_consumer_upsert` return every refusal of
  the broker as `ARBITRO_ERR_BROKER`. They took each one for "it is there
  already" and returned the id of whatever had the name: a stream whose filter
  overlaps another one's looked like a success.
- `arbitro_stream_exists` and `arbitro_consumer_exists` return an error when the
  broker did not say yes or no, for example without the permission. That was 0.
- A delay of more than 7 days is `ARBITRO_ERR_ARG`. The broker refused it later,
  where nobody looked.
- After the connection has ended for good every call returns the reason,
  `ARBITRO_ERR_CLOSED` or `ARBITRO_ERR_AUTH`. `arbitro_publish` still said ok.
- A call that waits when the connection breaks returns `ARBITRO_ERR_CLOSED` at
  once, and not `ARBITRO_ERR_TIMEOUT` later.
- `arbitro_service_create`: `max_inflight` is for all instances together, and more
  than 65,535 is `ARBITRO_ERR_ARG`; so is a name of more than 58 characters.
- A service reply that does not fit is `ARBITRO_ERR_TOOLARGE`, with its size in
  `out_len`. It was cut, and ok.
- Removed: `acks_deferred`, `acks_confirmed` and `acks_expired` in
  `arbitro_metrics_t`. Acks are not put aside any more.
- `arbitro_client_flush`, `arbitro_client_flush_acks` and
  `arbitro_client_flush_nacks` do the same: they send all that is queued.

### Added

- `arbitro_msg_ack_sync`: an ack that waits until the broker has it, and says
  whether the broker waited for it. It needs a broker that answers acks; an older
  one does not, and the call times out. `arbitro_msg_ack` is as it was.
- `max_buffered_bytes` in `arbitro_opts_t`: how much is held back while a callback
  waits for a reply. It was always 64 MiB, which is the default.
- `arbitro_client_errcode`: why the broker refused. All its codes are there as
  `ARBITRO_ERRCODE_*`, and `arbitro_errcode_str` names them.
- `arbitro_publish_delayed_with_id` and `arbitro_publish_delayed_sync_with_id`.
- `arbitro_service_unhandle` takes a handler away.
- `ARBITRO_MAX_DELAY_MS`, `ARBITRO_SERVICE_REPLY_MAX`, and
  `arbitro_metrics_t.unknown_frames`.

### Fixed — lost, repeated or late

- Acks and nacks in a burst: of 50,000 acks with nacks among them 49,756 arrived,
  and 100,000 in one go never came to an end.
- Publishes, acks, nacks and an unsubscribe leave in the order of the calls. An
  unsubscribe or a nack could overtake acks, and their messages came back.
- `arbitro_client_close` lost what was sent last. It now waits until the broker
  has read all of it, about two seconds at most.
- Messages, and the first tick of a cron, that came before the reply to the
  subscribe were dropped.
- A second subscription on a consumer got the messages of the first one too, in a
  queue.
- After a reconnect all subscriptions and crons are opened again before anything
  else happens. If that breaks it is tried again; it ended the client.
- The wait between two attempts grew twice for a connection that broke while the
  subscriptions were opened again. And a broker that accepts and hangs up was
  dialled 54 times in 300 ms.

### Fixed — hung or crashed

- Every call has a deadline, also when the broker does not read, stops in the
  middle of a frame, or says nothing during the TLS handshake.
- A call that waits, inside a callback, returned `ARBITRO_ERR_PROTOCOL` when
  messages were coming in. It works now; those messages are handed over after the
  callback.
- `arbitro_client_close` inside a callback, and a large publish that had to wait,
  crashed.
- `arbitro_client_stop` is heard during a reconnect, and when it comes before
  `arbitro_client_run`.
- A frame larger than `frame_buf_size` is received. It ended the connection.
- 64 refused subscriptions used up all places; a subscribe that timed out stayed
  open in the broker.
- With TLS, two clients in one process shared the settings of the first one, its
  CA as well.

### Fixed — services

- Two processes gave their instances the same number, so one could get the reply
  to a request of the other. The number is random now.
- A request that no handler is registered for was acked, and so it was lost. It
  comes again after 250 ms, here or at another instance. So does one whose handler
  failed: that came back at once, thousands of times a second.
- `get` answers `get` and `get.<anything>`; `get.new` found no handler. Of several
  that fit the longest name counts. A second handler for the same method takes the
  place of the first; it was never called.
- A request that the broker refuses, or whose service is destroyed, returns at
  once. The deadline covers the whole call: with 100 ms it could take 5 seconds.
- `arbitro_service_destroy` may be called inside a handler, and it does not end the
  other instances on the same connection.

### Fixed — lists and streams

- `arbitro_consumer_list` returned ids that no consumer has. Both lists stopped at
  1,000 entries.
- A `max_age_ms` under 1,000 kept the messages for ever. It is rounded up to
  seconds.

## [0.3.0] — 2026-08-17

### Added — `arbitro_subscribe_batch`: N subscriptions in one round-trip

- **`arbitro_subscribe_batch(c, stream_id, consumer_id, entries, count, results)`**
  opens `count` filtered subscriptions on one consumer in a SINGLE round-trip.
  `count` `arbitro_subscribe` calls cost `count` round-trips; the broker's
  work per subscription is a filter check and a binding, so the trip is nearly
  the whole cost. A NULL/zero-length entry filter inherits the consumer's.
- `results` (optional, `count` slots) carries a per-entry verdict in request
  order: `code == 0` means accepted. Returns `ARBITRO_OK` when every entry was
  accepted, `ARBITRO_ERR_BROKER` when some were refused — the accepted ones
  are live, `results` names the rest — or a negative error for a whole-frame
  failure, in which case nothing was subscribed.
- Free subscription slots are counted BEFORE the round-trip: claiming half a
  batch and then running out would leave the caller with no way to tell which
  half took.
- Requires a broker with `SubscribeBatch` (0x0303). `arbitro_subscribe` and
  `arbitro_subscribe_filter` are unchanged.

### Breaking

- **`arbitro_msg_t.subject_hash` is now `sub_id`**, and likewise on
  `arbitro_msg_owned_t`. Code reading the old field name no longer compiles.

  This corrects a name, not a layout: offset +4 of `DeliverBody` has always
  carried the id of the subscription a copy was delivered for (see
  `arbitro-proto` `deliver_frame.rs`). The wrong name mattered because an ack
  must echo that id — the broker opens one pending per subscription, so acking
  under another subscription's id leaves the real one outstanding until
  `ack_wait` fires.

### Added

- **Client-owned subscription ids and local fan-out.** The broker sends one
  wire copy per `(connection, consumer)`, stamped with whichever subscription
  matched; siblings sharing that consumer never see their own copy. The client
  now allocates its own ids (from 1; 0 means "unset" to the broker), routes
  deliveries by subscription id, and fans each one out to every sibling whose
  filter accepts the subject. A lone subscription skips the filter check.
  Resubscribing after a reconnect sends the same id it was given, rather than
  the hardcoded 0 it used to send.

  `arbitro_subscribe_filter()` is how a subscription declares a filter of its
  own. It must be COVERED by its consumer's filter, or nothing is delivered.

### Fixed

- **The integration suite ran again.** Most of it claimed `>` as its stream
  filter, which the broker has refused since catalog admission rules landed —
  so `stream_upsert` failed and the failure read downstream as "nothing was
  delivered". 111 checks across seven files were failing for that reason
  alone, none of them for a client defect. Filters and subjects are now scoped
  under each test's own stream.
- **`bench_limits` measured nothing**, for the same reason, in all four
  stages.

### Known gaps

- No coverage of reconnect behaviour or malformed-frame handling. Thirteen
  checks name those cases and skip: five need a harness that kills the broker
  out of process, seven need a mock broker that emits corrupt frames, one
  needs a pull-mode API the header does not expose.
