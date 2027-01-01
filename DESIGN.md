# Logmantle interface · revision 1

For v2 engine architecture see [ADR 0010](docs/adr/0010-snapshot-authority.md)
and [publication, transfer and recovery](docs/V2-ENGINE.md). The revision 1
interface below describes the released console. A v2 operator should use
the CLI or SDK for retention, receipt reconciliation and image export.

Approved by the owner. This document covers the local
read-only console, public overview and recorded demo.

## Visual rules

Use white #FFFFFF for the page, #F6F7F8 for headers, code and
hover, #191D22 for text, #515B66 for secondary text, #CDD2D8
for dividers and #737D88 for control outlines. The only accent
is #1455A0 for links, primary actions, selection and focus.
Use white text on filled accent buttons. Underline inline links.
Show every state in words. Use weight and a left rule for the
selected row. No shadows, brand graphic, icons or charts.

Use system-ui, sans-serif at 14/20 px throughout the console,
13/18 for labels, 18/24 semibold for sections. Use ui-monospace,
Menlo, Consolas, monospace at 13/20 with tabular numerals for
values, times and commands. Right-align comparable numbers.
Overview prose uses 16/24 and a 32/38 semibold title.
Limit prose to 66ch. Use 4, 8, 12, 16, 24 and 32 px spacing.
Cap content at 1184 px with 24 px gutters. Navigation is 48 px
high. Table rows are at least 36 px with 8 px vertical padding.
Use 1 px borders, square tables and 4 px controls. Instant
updates, no animation, including with reduced motion.

## Local console

Plain text product name. One navigation row. Underline the
current destination and set aria-current. No repeated title.
Each address preserves its destination on reload. Keep group
names, payloads and credentials out of URLs and saved settings.

~~~
Logmantle   Cluster   Stream   Consumers   Failures
---------------------------------------------------------------
<cluster>   <last ready leader or uncertainty>        [Refresh]
Voter Role Term Reachable Ready Commit Applied Log MiB Seen UTC
<one row per configured voter, always in ID order>
---------------------------------------------------------------
Leader observation   Follower   Matched index   Behind (entries)
~~~

Sample independently every 5 s while visible with one bounded
round in flight. Reachable means valid matching status. Ready
requires a fresh successful readiness response from that voter.
Keep timestamps per row. If reports conflict or expire, suppress
the summary leader and say why. Label observations asynchronous.
Show match and gap only from one leader's progress report. A
commit or applied index is a Raft index. Storage shows used
versus capacity. No estimated global snapshot.

~~~
Stream position <last offset>    From [offset] [Go] [Back] [Next]
Offset              Bytes                              Inspect
<offset>            <size>                              [View]
---------------------------------------------------------------
Offset <n>   [Base64] [Hex] [UTF-8 if valid]            [Close]
<wrapped, escaped, selectable bytes>
~~~

Read committed pages via a fixed, authenticated client. Default
25 records within the wire cap. Use the reply's next offset.
Back uses previous page starts. Disable unavailable actions at
the bounds. A selected row opens an inline inspector below the
table. Base64 is lossless and the default. No fabricated times,
producer names or Raft indexes. Clear the inspector on paging.

~~~
Consumer group [name] [Read]
Group      Last processed     Committed offset     Lag (events)
<selected group in the configured principal's namespace only>
~~~

Zero means no progress. Show lag as high-water minus checkpoint
only from a common applied view or identical checkpoint reads
bracketing a committed page on the same cluster. Otherwise mark
it unavailable. Never enumerate identities or reset offsets.

~~~
Recorded simulation [scenario]   Seed <seed>     <check result>
Step [Previous] [--------|------] [Next] [Reset]    <n> / <end>
Time   Voter   Event                 | Evidence for selected step
<t>    <id>    <action/outcome>      | <term, indexes, evidence>
~~~

Failures leaves live polling. Only bundled, versioned evidence.
Show leader, connectivity, request, outcome, commit, recovery
and invariant transitions in stable trace order. Selection
updates evidence and cursor together. Distinguish an unknown
client result from subsequent durable evidence. Show passed,
failed and inconclusive checks separately and give the exact
native replay command. No uploads or operational controls.

## Public pages

~~~
Logmantle      Overview    Demo    Documentation    GitHub
Replicated event logs.
A Go-based event-log engine with Raft replication,
durable storage and deterministic failure testing.
[Try demo]   [Install]
<one real console capture, caption and equivalent alt text>
Install    <verified archive commands and native quickstart>
Scope      <tested systems, limits, links to operational docs>
~~~

Install jumps to the commands. Use project-relative static
assets. The demo opens directly at demo/ with the same public
navigation. Reuse the timeline and inspector above, adding a
three-row voter table and the committed offsets observed at
the selected transition. Show stopped or isolated voters
explicitly. Offer healthy replication, leader loss and quorum
restoration, and lost reply with an identical retry. Show the
duplicate receipt and unchanged offset beside retry evidence.
Reset returns to the first step. No autoplay. Label the source
"Recorded simulation" at all times. Fetch only same-site
recordings, never an operator address.

## Failure states, access and small screens

Use textual loading status with aria-busy. After a failed poll
mark unavailable immediately. Label old samples stale after
10 s, with last success time, and clear readiness. Use explicit
empty stream, end of stream and no progress text. Distinguish
invalid offset, authentication failure and unavailable quorum.
Clear sensitive data on failure. No raw backend errors.

Keep the live service loopback-only. Validate exact authority
and same origin, require a private authenticated session and
pin the upstream cluster at launch. No credential material in
page source. No payload routes on the metrics server. Disable
caching and framing. Use text nodes for untrusted values.

Below 760 px use 12 px gutters, wrapping navigation and 44 px
touch targets. Put evidence under the timeline. Keep the three
voters in a horizontally scrollable labelled table region with
sticky ID column. Smaller tables and controls wrap within the
viewport. At 320 px the page itself must not scroll sideways.

Use landmarks, skip link, native buttons, labelled forms,
captions and scoped headers. Tab follows reading order. Provide
2 px accent focus outlines with 2 px offset. Enter submits.
Escape closes inspection and restores focus. Arrow keys step
the native range input. Home and End seek. Announce actions
and state changes politely without reading every poll. Keep
selection and focus stable during refresh. Check at 200% zoom,
keyboard only and with reduced motion.
