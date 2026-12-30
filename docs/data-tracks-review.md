# Review of the `data-tracks` branch

- **Reviewed:** `master...data-tracks` at commit `553bd20` (2 commits, 21 files, about 3,300 added lines).
- **Date:** 2026-12-30.
- **Result:** 10 findings, all reproduced. Findings 2, 4 and 7 are fixed, and finding 3 is documented.
  Fix findings 1 and 5 before the merge.
- **Tests:** one for each open finding, on the branch `data-tracks-review`. They assert the correct behaviour,
  so **they fail until the finding is fixed**.

The source line numbers are those of the branch `data-tracks-review`.
Paths that start with a crate name, such as `moq-mux-0.10.25/src/...`, are in the cargo registry at the
version that `Cargo.lock` holds.

## Specifications

| Short name | Document | Why this revision |
|---|---|---|
| hang-03 | [Media over QUIC - Hang](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-03) | The catalog fields of the `hang` 0.21.25 crate (`archive`, `compression`) match it. hang-04 removed them. |
| lite-06 | [Media over QUIC - Lite](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-lite-06) | The newest version that `moq-net` 0.3.24 offers by default. |
| msf-01 | [MOQT Streaming Format](https://datatracker.ietf.org/doc/html/draft-ietf-moq-msf-01) | The `moq-msf` 0.5.2 crate names it. |
| mpegts-00 | [MoQ MPEG-TS Catalog Extension](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-mpegts-00) | `moq-mux` 0.10.25 uses its `verbatim` record for PES streams. |
| flate-00 | [DEFLATE Compressed Tracks for MoQ](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-flate-00) | Published together with hang-03. |

msf is a draft of the IETF MoQ working group. The others are individual drafts of the `moq-dev` author, so they
describe this implementation and are not an agreed standard. All of them are work in progress.

## Summary

| # | Finding | Spec | Where | Reproduced with | Test |
|---|---|---|---|---|---|
| 1 | Data tracks do not work on `.msf` broadcasts | not covered by msf-01 | [catalog.rs:110](../native/ex_moq/src/catalog.rs#L110) | real relay | [data_track_test.exs:282](../test/data_track_test.exs#L282) |
| 2 | A snapshot subscriber gets stuck on an old value | **breaks** hang-03 §4.6.3 | fixed | track reader | [data.rs:1339](../native/ex_moq/src/broadcast_consumer/data.rs#L1339) |
| 3 | JSON snapshots are changed on delivery | allowed | [data.rs:760](../native/ex_moq/src/broadcast_consumer/data.rs#L760) | real relay | none, documented |
| 4 | The rate limit does not cover the decoding work | no rule | fixed | track reader | [data.rs:1473](../native/ex_moq/src/broadcast_consumer/data.rs#L1473) |
| 5 | Lost KLV groups are not reported | no rule | [data.rs:324](../native/ex_moq/src/broadcast_consumer/data.rs#L324) | track reader | [data.rs:1494](../native/ex_moq/src/broadcast_consumer/data.rs#L1494) |
| 6 | A data track named `timeline.z` blocks all media tracks | follows from hang-03 §7.1 | [broadcast_producer.rs:168](../native/ex_moq/src/broadcast_producer.rs#L168) | real relay | [data_track_test.exs:305](../test/data_track_test.exs#L305) |
| 7 | A failed patch loses the good document before it | no rule | fixed | track reader | [data.rs:1356](../native/ex_moq/src/broadcast_consumer/data.rs#L1356) |
| 8 | An empty `broadcast` reference is refused | **breaks** hang-03 §4.8.1 | [data_track.rs:158](../native/ex_moq/src/data_track.rs#L158) | catalog parser | [catalog.rs:470](../native/ex_moq/src/catalog.rs#L470) |
| 9 | A failed `add_data_track` leaves its catalog entry behind | no rule | [broadcast_producer.rs:176](../native/ex_moq/src/broadcast_producer.rs#L176) | real relay | [data_track_test.exs:310](../test/data_track_test.exs#L310) |
| 10 | A re-created KLV group is delivered twice | lite-06 §6.3.2 | [data.rs:381](../native/ex_moq/src/broadcast_consumer/data.rs#L381) | track reader | [data.rs:1509](../native/ex_moq/src/broadcast_consumer/data.rs#L1509) |

"Track reader" and "catalog parser" mean that the test calls the Rust code directly with a track or
catalog made for the case. For findings 2, 5 and 10 it is not known how often a real network
causes them.

## Fix before the merge

### 1. Data tracks do not work on `.msf` broadcasts

`create_broadcast_consumer/3` reads the MSF catalog when the name ends in `.msf`
([native.ex:259](../lib/native.ex#L259)). moq-mux writes only video and audio tracks to that
catalog, so `media.json` and `media.binary` are always empty in `split_typed`.

Observed on `live/drone.msf`:

- `add_data_track/4` and `send_data/4` return `:ok`.
- The subscriber gets `:moq_catalog` but no `:moq_data_catalog`.
- `subscribe_track/4` leads to `{:moq_track_error, 1, "not advertised in the catalog"}`.

The same calls on `live/drone` deliver the value. The unit test `a_typed_catalog_reports_the_same_entries`
does not find this, because it builds the typed catalog by hand.

**Suggested fix:** return an error from `add_data_track/4` on a `.msf` broadcast, and document the limit.

**References:** `moq-mux-0.10.25/src/catalog/producer.rs:921` (`to_msf_media`),
`moq-mux-0.10.25/src/catalog/msf/consumer.rs:113` (`from_msf`).

**Spec:** [hang-03 §4.6](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-03#section-4.6) defines the `json` and `binary` sections for the hang catalog only, and says that
nothing else in the broadcast announces these tracks. msf-01 has no such sections. Its own way to carry data such as
GPS positions is the event timeline track ([msf-01 §8](https://datatracker.ietf.org/doc/html/draft-ietf-moq-msf-01#section-8), [msf-01 §10.5](https://datatracker.ietf.org/doc/html/draft-ietf-moq-msf-01#section-10.5)), which ExMoQ does not write.
Custom root fields are permitted, but other parsers ignore them ([msf-01 §5](https://datatracker.ietf.org/doc/html/draft-ietf-moq-msf-01#section-5)).

**Test:** [`a data track on an .msf broadcast is refused or reaches the subscriber`](../test/data_track_test.exs#L282)

### 2. A snapshot subscriber gets stuck on an old value

The inner loop of `read_snapshots` waited only for the next frame of the current group. If that group stayed
open, the reader did not see that newer groups arrived.

Values received in 1 second, when group 0 stays open and groups 1 to 3 arrive complete (a one-time comparison,
the stock consumer is not part of the test):

| Case | ExMoQ before the fix | Stock `moq_json` consumer |
|---|---|---|
| Group 0 finished (control) | 0, 1, 2, 3 | 0, 1, 2, 3 |
| Group 0 open, `max_age` 5 s | 0 | 0, 1, 2, 3 |
| Group 0 open, `max_age` 5 s, timestamps do not advance | 0 | 0, 1, 2, 3 |
| Group 0 open, `max_age` 0 (the default `latency_ns`) | 0, 1, 2, 3 | 0, 1, 2, 3 |

The wait ends when the newer timestamps are `latency_ns` ahead. If the timestamps do not advance, this
limit is never reached.

**Fixed:** `read_snapshots` also selects on `track.next_group()`, and changes to the newer group when the current
one has no more frames ready.

**References:** `moq-json-0.5.22/src/snapshot/consumer.rs:73` (`poll_next` goes to the newest group first),
`moq-net-0.3.24/src/model/track.rs:631` (`is_stale`).

**Spec:** [hang-03 §4.6.3](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-03#section-4.6.3): a snapshot group "supersedes the previous one, so a consumer reads only the newest
group". The wait can be endless because [lite-06 §6.2](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-lite-06#section-6.2) expires a group by timestamps only: "Timestamps are the
only measure".

**Test:** [`a_newer_snapshot_does_not_wait_for_an_open_group`](../native/ex_moq/src/broadcast_consumer/data.rs#L1339)

### 4. The rate limit does not cover the decoding work

Only values that went out were charged to `Budget`. A value that was decoded and then rejected, or replaced by a
newer one, cost nothing.

Measured before the fix, on a development Mac with a release build:

| Input | On the wire | Decoded | Time |
|---|---|---|---|
| 30 valid snapshot documents, 3 delivered | 18 KB per frame | 4 MiB per frame | about 46 ms per frame |
| 100 log values, invalid at the last byte | 4 KB per frame | 400 MiB in total | 0.07 s, no wait |

At 46 ms for each 18 KB frame, about 3 Mbit/s from one publisher keeps one thread of the shared tokio
runtime busy. All sessions share that runtime. This matters if publishers are not trusted.

**Fixed:** in three parts.

- Each subscription has a second budget for the bytes that it decodes, also if the value is rejected. While it is used
  up, a snapshot track skips to the newest group without decoding the groups in between.
- Work on more than 16 KiB runs in `spawn_blocking`: decompress, parse, print, and free a document.
- The JSON check builds no tree. It is 1.6 to 3 times faster, and needs no memory instead of up to 100 MB.

The longest time that another task had to wait for a thread, with 6 documents of 4 MiB in each session and
2 runtime threads (median of 5 runs):

| Sessions | Before | After |
|---|---|---|
| 1 | 2.0 ms | 3.0 ms |
| 4 | 49.5 ms | 5.7 ms |

With one session the other thread was free, so there was nothing to gain.

**Spec:** no rule covers the total decoding work. [flate-00 §6](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-flate-00#section-6) requires a limit on the decompressed size of each
object, and `max_payload` does that. The limit that this finding is about is the one that ExMoQ documents itself.

**Tests:** [`rejected_values_are_not_free`](../native/ex_moq/src/broadcast_consumer/data.rs#L1473),
[`rejected_snapshots_are_not_free_and_do_not_hold_the_newest_one`](../native/ex_moq/src/broadcast_consumer/data.rs#L1394),
[`a_large_document_does_not_hold_the_thread`](../native/ex_moq/src/broadcast_consumer/data.rs#L1441),
[`a_used_up_budget_does_not_delay_the_end_of_a_track`](../native/ex_moq/src/broadcast_consumer/data.rs#L1421)

### 5. Lost KLV groups are not reported

`let Ok(Some(frame)) = group.read_frame().await else { break }` treats a read error as the normal end of the
group. In the test, group 1 of 3 is aborted. The subscriber gets the values of groups 0 and 2 and no
`:moq_data_dropped`.

A KLV set does not replace the one before it, and
[native.ex:304](../lib/native.ex#L304) says that skipped values are reported.

**Suggested fix:** match `Err(e)` apart from `Ok(None)`, and call `sink.drop_value(e.to_string())`.

**Spec:** a reset group is normal: either side "MAY reset the stream at any time" ([lite-06 §6.3.2](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-lite-06#section-6.3.2)). Each PES
is in its own group ([mpegts-00 §5](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-mpegts-00#section-5)), so one reset loses one complete KLV value. No spec requires a consumer to
report that. The promise comes from the ExMoQ documentation.

**Test:** [`a_lost_klv_group_is_reported`](../native/ex_moq/src/broadcast_consumer/data.rs#L1494)

## Smaller problems

### 3. JSON snapshots are changed on delivery (documented)

`DocumentDecoder::take_value` prints a `serde_json::Value` again instead of delivering the bytes that arrived.

```text
sent      {"id":123456789012345678901234,"b": 1,"a":18446744073709551615,"b":2}
snapshot  {"a":18446744073709551615,"b":2,"id":1.2345678901234569e+23}
stream    {"id":123456789012345678901234,"b": 1,"a":18446744073709551615,"b":2}
```

Integers over 64 bits change their value, keys are sorted, and duplicate keys and spaces are removed.
A hash or signature of the document no longer matches. `:stream` and `:binary` tracks keep the bytes.

**Decision:** keep the behaviour and document it. See "The text of a JSON snapshot" in
[data_track_format.ex](../lib/data_track_format.ex).

**Spec:** this is allowed. [hang-03 §4.6](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-03#section-4.6) says that a generic consumer can "parse, inspect, and re-serialize a
JSON track". [RFC 7396 §2](https://www.rfc-editor.org/rfc/rfc7396.html#section-2) does not expect a merge patch to keep white space, member order or number precision.
[RFC 8259 §6](https://www.rfc-editor.org/rfc/rfc8259.html#section-6) makes only integers up to 2^53-1 interoperable, and [RFC 8259 §4](https://www.rfc-editor.org/rfc/rfc8259.html#section-4) calls the result of duplicate
names unpredictable. So a publisher cannot rely on the exact bytes.

### 6. A data track named `timeline.z` blocks all media tracks

moq-mux creates its own `timeline.z` track together with the first media track.
`add_data_track(producer, "timeline.z", ...)` returns `:ok`, and then each `add_track/6` returns
`{:error, "media_producer failed: moq: duplicate"}` until the data track is removed.
The names `catalog`, `catalog.json` and `catalog.json.z` are already refused, with `create_track failed: duplicate`.

**Suggested fix:** refuse `timeline.z` with `:track_already_exists`.

**Reference:** `hang-0.21.25/src/timeline.rs:44` (`DEFAULT_NAME`).

**Spec:** a track name is unique within its broadcast ([lite-06 §3.3](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-lite-06#section-3.3)). `timeline.z` is only the RECOMMENDED name
of the timeline ([hang-03 §7.1](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-03#section-7.1)), but moq-mux always uses it. hang-04 has no timeline track any more.

**Test:** [`a data track cannot take the name of the media timeline`](../test/data_track_test.exs#L305)

### 7. A failed patch loses the good document before it

A failed `delta` clears the document in the decoder. If the subscription was over its rate limit, the good
document was not printed yet, so an older value went out instead.
[native.ex:327](../lib/native.ex#L327) says that the newest value always arrives.
Below the rate limit the document was delivered correctly.

**Fixed:** while a document waits, `DocumentDecoder` tries a patch on an empty document first. JSON documents and
plain values now have separate decoder types, so the `unreachable!` is gone too.

**Reference:** `moq-json-0.5.22/src/snapshot/decoder.rs:99-127` (`delta`).

**Spec:** [hang-03 §4.6.3](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-03#section-4.6.3) calls a snapshot track lossy, so the loss of one value is not a violation. The promise
that the newest value arrives comes from the ExMoQ documentation.

**Tests:** [`a_failed_patch_does_not_lose_the_document_before_it`](../native/ex_moq/src/broadcast_consumer/data.rs#L1356),
[`a_document_waits_unchanged_while_bad_patches_arrive`](../native/ex_moq/src/broadcast_consumer/data.rs#L1372)

### 8. An empty `broadcast` reference is refused

An entry with `"broadcast": ""` names the broadcast of the catalog itself, but it is reported as
`{:unsupported, {:broadcast, ""}}`. The reference `"."` is different: it names the parent, so it is correct to
report that one as unsupported.

**Suggested fix:** return `Unsupported::Broadcast` only if the reference is not empty (`!broadcast.is_empty()`).

**Spec:** [hang-03 §4.8.1](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-03#section-4.8.1): "An empty reference resolves to the catalog broadcast itself", and `.` in a catalog
served by `room/transcode` resolves to `room`. [hang-03 §4.6.5](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-03#section-4.6.5) gives the field the same meaning for data tracks.

**Reference:** `moq-net-0.3.24/src/path/mod.rs:409` (`try_resolve` returns the base for an empty reference).

**Test:** [`an_empty_reference_names_the_same_broadcast`](../native/ex_moq/src/catalog.rs#L470), and
[`a_reference_to_the_parent_is_another_broadcast`](../native/ex_moq/src/catalog.rs#L478), which passes already.

### 9. A failed `add_data_track` leaves its catalog entry behind

`mutate` changes the catalog in memory before it publishes, and does not undo the change on an error.
The entry stays, and `remove_track/2` does not remove it, because the name was never added to `self.data`.
All later `add_data_track/4` and `add_track/6` calls then fail with `frame too large`.

The test needs a track name of 33 MB to cause this.

**Suggested fix:** call `mutate` with `data_track::retire` in the error branch, and limit the length of a track name.

**Reference:** `moq-mux-0.10.25/src/catalog/producer.rs:388` (`mutate`) and `:780` (`commit`).

**Spec:** none, this is internal to the publisher.

**Test:** [`a data track that the catalog cannot hold does not block other tracks`](../test/data_track_test.exs#L310)

### 10. A re-created KLV group is delivered twice

If a group is aborted after its value was read, and is then created again with the same sequence, `InSequence`
returns it a second time. `read_log` handles this case with `resume`
([data.rs:463](../native/ex_moq/src/broadcast_consumer/data.rs#L463)), but `read_sets` does not.

**Suggested fix:** remember the sequences that were delivered recently, and skip repeats.

**Spec:** a publisher MUST NOT send the same group twice on one subscription, but a subscriber that reads from more than
one publisher "is responsible for [...] ignoring any frame it has already received" ([lite-06 §6.3.2](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-lite-06#section-6.3.2)). A group
that arrives as a stream and as a datagram MUST be deduplicated by its sequence ([lite-06 §6.4](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-lite-06#section-6.4)).

**Test:** [`a_klv_group_that_is_created_again_is_delivered_once`](../native/ex_moq/src/broadcast_consumer/data.rs#L1509)

## Other differences from the spec

These are not in the count above, and they have no tests. The first two look like deliberate choices.

- **A bad data entry does not end the catalog.** [hang-03 §4.8.1](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-03#section-4.8.1) says that a consumer MUST reject a catalog with a
  reference that escapes the root, "rather than [...] ignoring the rendition". [mpegts-00 §5](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-mpegts-00#section-5) says the same about an
  unknown `framing`. ExMoQ reports such a data entry as unsupported and keeps the media
  ([catalog.rs:28](../native/ex_moq/src/catalog.rs#L28) explains why). [hang-04 §2.5](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-04#section-2.5) makes the rule stricter, for
  each malformed entry.
- **KLV in the `binary` section is not read as a snapshot.** If the `mime` is `application/smpte336m`, ExMoQ delivers
  every group ([data_track.rs:73](../native/ex_moq/src/data_track.rs#L73)). By [hang-03 §4.6.3](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-03#section-4.6.3) other consumers read
  only the newest group, and by [hang-03 §4.6.2](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-03#section-4.6.2) `mime` is only descriptive. So KLV that ExMoQ publishes this way
  can lose values in other players.
- **KLV on an `.msf` broadcast is not read.** [mpegts-00 §6.2](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-mpegts-00#section-6.2) puts the same `mpegts` section in an MSF catalog, but
  the MSF consumer ([catalog.rs:39](../native/ex_moq/src/catalog.rs#L39)) has no extension type, so the section is
  dropped. This is from reading the code, not from a test.

Newer drafts, for the next update of the crates:

- [hang-04 §5](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-04#section-5) moves compression from the catalog to the transport, and [hang-04 §2.2](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-hang-04#section-2.2) adds a `version` to
  each entry that a consumer MUST check. ExMoQ now puts an unknown `version` in `extra`.
- [mpegts-01 §4.2](https://datatracker.ietf.org/doc/html/draft-lcurley-moq-mpegts-01#section-4.2) replaces `verbatim` with `pesPacket` for PES streams. ExMoQ finds KLV through `verbatim`.

## Run the tests

The Elixir tests need `moq-relay`, like the other integration tests.

```sh
cargo test --workspace
mix test
```

Expected result while no open finding is fixed: 3 Rust tests and 3 Elixir tests fail. All tests that were on
`data-tracks` before pass (46 Rust, 32 Elixir), and so does the new test for the reference `"."`.

## Other checks

On the unchanged `data-tracks` branch, all of these passed:

- `mix test`: 32 passed, and again with 6 more seeds.
- `cargo test --workspace`: 46 passed.
- `cargo clippy --workspace --all-targets`, `mix credo --strict`, `mix dialyzer`: no warnings.
- `mix format --check-formatted`, `cargo fmt --check`: clean.

They ran with Elixir 1.20.5 on OTP 29.1.3. The repository does not pin a version.
