### Unreleased : Report by Exception, CSV import, array datatypes

Added:
- **Report by Exception (#14).** A new option on the device node, *Only send changed
  metrics*, leaves metrics out of DDATA (and the Store Forward queue) when their value,
  type and properties are the same as last sent. Template Instances are compared per
  member. DBIRTH always includes all metrics, and historical metrics are always sent. Off
  by default, so existing flows are unchanged.
- **Import and export device metrics as CSV (#51)**, from the Metrics tab of the device
  node. Accepts comma, semicolon and tab separated files with a name and a data type (or
  template name) per row. A file with invalid rows is refused with the line numbers.
- The device dialog opens faster for devices with thousands of metrics.

Fixed:
- **Only the first message buffered by the *mqtt sparkplug out* node was sent** when the
  Primary Host came online. The rest stayed in the queue.
- **`Bytes` metrics given as a `Buffer` were sent empty.** Typed arrays, `BigInt`s, and `NaN`
  or `Infinity` in `Float` and `Double` metrics are now also sent as given.
- **The node could stay offline until a restart** if the broker was unreachable and the only
  device was redeployed.
- Devices no longer send DDATA after the NDEATH when the Primary Host goes offline, or before
  the NBIRTH after a reconnect. With Store Forward, data is buffered after a reconnect until
  the Primary Host is known to be online.
- **Redeploying or deleting a single device** now sends its DDEATH, and no longer outputs
  each following DCMD twice.
- **Renaming the Edge Node** (`set_name` or `set_group`) now reconnects. Before, the NDEATH
  registered with the broker kept the old name, and Rebirth commands were only handled for
  the old name. As with any new connection, `bdSeq` is incremented.
- A Rebirth command is no longer handled twice after a reconnect.
- The `connect` command no longer starts a second client while the node is reconnecting. The
  two kept disconnecting each other.
- **`ws://` and `wss://` brokers could not be used with `http_proxy` set**: the broker node
  failed with "HttpsProxyAgent is not a constructor".
- After buffered data had been sent, the next REBIRTH marked the current values in the
  DBIRTH as historical.
- **A metric using a template the broker no longer has was turned into an `Int8`** by
  opening the device and pressing Done. The template name is now kept, and shown as
  missing.
- Metric `properties` (e.g. engineering units) in a flow are no longer removed by opening
  the device and pressing Done.
- **Array metrics could not be used (#102).** The Sparkplug B 3.0 array datatypes
  (`Int8Array` ... `DateTimeArray`) were missing from the device node's datatype lists,
  so a definition using one was refused with "Invalid datatype StringArray" (or, from the
  config, mistaken for a Template name). They also could not have been sent:
  sparkplug-payload 1.0.3, still the latest release, encodes an array metric with
  datatype 0 and no value, and decodes one as `null` (eclipse-tahu/tahu#317). The plugin
  now encodes and decodes the array types itself, following the spec's "Datatype
  Details" (little-endian packed `bytes_value`, NUL-terminated strings, MSB-first
  bit-packed booleans with a 4-byte count). This covers top-level metrics and members of
  (nested) Templates. Payloads without array metrics are encoded exactly as before.
- Array elements are validated before they are sent. An element that is not a valid value
  for its type (`null`, `""`, `"abc"`, ...) fails the message with an error naming the
  metric. It is not sent as 0, or as the text "null".
- The editor offers the array types for device metrics and Template members. Template
  parameters still list only scalar types, because a Sparkplug parameter has no field
  that can carry an array.

### 3.1.1 : nested templates (UDT arrays)

A Template definition that referenced another Template could not be used at all. Four
separate faults conspired, and each hid the next: the NBIRTH failed to encode, so
nothing birthed; once it encoded, nested values were dropped on every rebirth; and the
editor and the runtime disagreed about how such a member is stored in the first place.
Nested definitions - and therefore Ignition-style UDT arrays, an indexed set of
instances of one item type - now work end to end.

Fixed:
- **A definition containing a Template-typed member could not be published.** The
  member carries no value of its own, and the encoder dereferences `value.metrics`
  unconditionally, so encoding the NBIRTH threw `TypeError: Cannot read properties of
  undefined (reading 'metrics')`. The Edge Node reported "Unable to encode NBIRTH
  message" and no NBIRTH was sent, so no device ever birthed either. `getTemplates()`
  now backfills such a member with an instance stub carrying the referenced
  definition's member list, so the NBIRTH still describes the nested structure. This
  extends the existing backfill that already did the same for an empty DataSet member,
  and recurses to any depth with a guard against a definition that references itself.
- **Nested member values were lost on REBIRTH.** `trySendBirth` and the DDATA merge
  both flattened a cached instance with `flat[metric.name] = metric.value`, one level
  deep. For a nested member that maps the whole instance object under its own name,
  which `buildTemplateInstance` cannot slice apart again, so every nested member was
  rebuilt as null. Two consequences: a partial update wiped the cached siblings, and
  the DBIRTH following a REBIRTH announced the right structure with empty values. A
  new recursive `flattenInstanceMetrics` replaces both call sites.
- **The editor and the runtime disagreed on how a nested member is stored.** The
  configuration UI writes the referenced definition's name as the member's type
  (`{name: "0_item", type: "MyItemTemplate"}`), while Sparkplug expresses it as
  `{type: "Template", templateRef: "MyItemTemplate"}`. The runtime only recursed on the
  latter, so a member created in the editor was treated as a scalar of an unknown type
  - and rather than failing, the encoder silently emitted it with no datatype at all.
  Anything built through the UI was therefore quietly inert. `getTemplates()` now
  normalises the editor's form to the Sparkplug one; both are accepted, and existing
  flows using either need no change.
- **The editor displayed a nested member as `Int8` and destroyed it on save.** The type
  dropdown offers primitive datatypes plus the names of other defined templates, and
  has no `Template` entry, so a member stored in the Sparkplug form matched no option
  and the `<select>` fell through to its first entry. Saving read that fallback back
  out, rewriting the member to `Int8` and discarding its `templateRef` - so merely
  opening a broker configuration and pressing Done flattened a working nested
  definition. The dropdown now selects on `templateRef`, and keeps the current
  selection available even when the referenced definition has not been rendered into
  the list yet, which otherwise reintroduced the same fallback whenever a template was
  defined after the one referencing it.

The three runtime fixes have tests in `test/sparkplug_device_template_spec.js` that
fail without them, covering a nested definition through DDATA, a partial update
followed by a REBIRTH, and a member written in the editor's form. The editor changes
themselves are not covered - the suite has no browser harness - and were verified by
hand against a nested definition.

### 3.1.0 : session lifecycle conformance

Everything under `Fixed:` below, and the alias and protocol-version behaviour changes,
were catalogued by the `node-red-contrib-mqtt-sparkplug-plus-wmonitor` fork
(ISC, Michael Sadowski), which branched from v2.2.4 and fixed them there. They were
re-verified and fixed independently against this code base. The MQTT 5.0 editor
support is new here. Every item has a test in `test/sparkplug_lifecycle_spec.js` that
fails without its fix.

**Added: MQTT 5.0 can now be selected.** The broker configuration gains a Protocol
setting offering MQTT V3.1.1 (the default, and what every existing configuration
keeps) and MQTT V5.0. Previously the protocol version existed in the configuration
but had no editor control *and* was never passed to the MQTT client, so every
connection was 3.1.1 whatever the flow said. Selecting 5.0 also allows CONNECT user
properties to be set. Only these two versions are offered - Sparkplug B permits no
others - and a flow carrying any other value is treated as 3.1.1.

**Behaviour change: Clean Session is no longer configurable.** A Sparkplug Edge Node
MUST connect with Clean Session true, and with MQTT 5.0 with Clean Start true and a
Session Expiry Interval of 0, so that no session outlives its connection and the
broker cannot replay data from a dead session after the next NBIRTH
(tck-id-principles-persistence-clean-session-311,
tck-id-principles-persistence-clean-session-50). The editor never offered the choice,
but the runtime honoured it, so **a flow hand-edited or imported with `cleansession`
false is now overridden** rather than allowed to produce a non-conformant Edge Node.

**Behaviour change:** metric aliases are now allocated per device rather than per
metric name. Two devices under one Edge Node that share a metric name previously
received the *same* alias, which breaks the requirement that an alias be unique
across the Edge Node's entire set of metrics (tck-id-payloads-alias-uniqueness).
Alias numbers therefore differ from previous releases; they are republished in every
birth message, so subscribers pick the new mapping up automatically.

Fixed:
- bdSeq now wraps from 255 to 0. It previously reached 256 before wrapping, one step
  outside the permitted range.
- bdSeq is taken, and the matching NDEATH re-registered as the will, for *every*
  CONNECT - including the automatic reconnects MQTT.js performs on its own.
  Previously only a deliberate connect advanced it, so every session after the first
  reused the first session's bdSeq, which
  tck-id-topics-nbirth-bdseq-increment forbids.
- bdSeq is kept in global context instead of the config node's own context, which
  Node-RED clears on redeploy. Surviving a full process restart additionally needs
  `contextStorage` configured in `settings.js`; without it behaviour is unchanged.
- The will is registered with an explicit retained flag of false
  (tck-id-message-flow-edge-node-birth-publish-will-message-will-retained).
- A negative Int64 metric no longer decodes as a huge positive number. Sparkplug
  carries Int64 in an unsigned protobuf field and `sparkplug-payload` only converts
  it back when its own `instanceof Long` check matches - which it does not, because
  protobufjs builds the value from a different copy of `long`. -42 arrived as
  18446744073709551574.
- MQTT connection errors are reported instead of being silently discarded, so a
  rejected certificate or bad credentials is visible rather than presenting as a
  connection that never comes up. Repeats of the same error are logged once, and
  reported again after a successful connection in between.
- Every metric in an NBIRTH now carries a timestamp. Template definitions come
  straight from the configuration and had none
  (tck-id-payloads-name-birth-data-requirement).
- With MQTT 5.0 the DISCONNECT sent on an intentional shutdown carries the
  'Disconnect with Will Message' reason code (0x04), so the broker publishes the will
  as well rather than discarding it
  (tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt50).
- MQTT.js no longer queues QoS 0 publishes while offline and flushes them after a
  reconnect. They arrived after the new NBIRTH had reset the sequence number, so the
  host saw the sequence jump backwards and asked for a rebirth. Replaying buffered
  data is Store Forward's job, and it replays with current sequence numbers.

### 3.0.0 : Sparkplug TCK conformance

**Behaviour change:** the Primary Host ID ("Destination") is now independent of
Store Forward. Setting it makes the Edge Node withhold NBIRTH until that host
publishes an ONLINE STATE message, whether or not Store Forward is enabled;
previously it had no effect unless Store Forward was on. The editor used to hide
the field whenever Store Forward was unchecked, so a configuration saved by an
older version may carry a Primary Host ID that was never set deliberately and was
never visible. **If an Edge Node stops birthing after upgrading, open its broker
configuration and clear the Primary Host ID** - the field is always shown in
3.0.0, the node status reads "waiting for primary host", and it logs that it is
waiting. Store Forward now governs buffering only, and on its own - with no
Primary Host ID - it buffers indefinitely, which the editor now warns about.

Fixed:
- NBIRTH is sent once per MQTT session; a repeated STATE ONLINE no longer emits a
  second NBIRTH re-using the same bdSeq (tck-id-topics-nbirth-bdseq-increment).
- A DISCONNECT packet is now sent after the NDEATH on an intentional disconnect
  (tck-id-operational-behavior-edge-node-intentional-disconnect-packet), without
  breaking reconnect.
- DBIRTH is no longer published while NBIRTH is being withheld pending a Primary
  Host, which could announce a device under an edge node that had never birthed.
- A rename via `set_name` / `set_group` births again under the new identity.

Changed:
- NDEATH and DDEATH are now published when Node-RED shuts down or the flow is
  redeployed. Previously neither was: the node disconnected cleanly, and a clean
  DISCONNECT tells the broker to discard the Last Will, so subscribers saw an edge
  node simply go quiet and never learned it had gone offline
  (tck-id-payloads-ndeath-will-message-publisher-disconnect-mqtt311).
- When a configured Primary Host goes from ONLINE to OFFLINE, the Edge Node now
  publishes an NDEATH, drops the MQTT connection and reconnects, rather than
  staying connected and silent. Subscribers therefore see the edge node leave and
  re-birth around a host outage instead of receiving no signal at all.
- STATE messages carrying a timestamp older than the last one seen are ignored, so
  a retained or out-of-order STATE can no longer drive the Primary Host status
  backwards.
- The Last Will is registered at QoS 1 rather than QoS 0, so the broker is required
  to acknowledge the NDEATH it publishes on an unexpected disconnect.
- A DBIRTH payload now carries the same timestamp as the metrics inside it, rather
  than one taken at publish time a moment later.

Added:
- Two Primary Host node statuses, so a withheld NBIRTH is visible rather than
  looking like a hang: **waiting for primary host** (blue ring) when the broker is
  connected but the host is not yet ONLINE, and **buffering - primary host
  offline** (blue dot) when data is also being queued. The latter replaces the
  previous "destination offline" text.

### 2.2.4 : Maintenance Release
Fixed:
- Templates with DataSets would throw an error when trying to send NBIRTH.

### 2.2.3 : Maintenance Release
Fixed:
- #86 - EventEmitter memory leak
- #92 - Rebirth command break with metric alias

### 2.2.2 : Maintenance Release
Fixed:
- Issue with template sub-metrics and rebirth where cached metrics would not be in the DBirth

### 2.2.1 : Maintenance Release
Fixed:
- Issue where template names and metrics based on templates could only be 1 level deep.

### 2.2.0 : Feature Realse
- #93 - Fixed issue where Metrics in NBirth would not get timestamp assigned
- #71 - Added support for Templates (UDTs) with new UI view
- #89 - Added unit test to ensure that NDEATH did not include seq

### 2.1.11: Maintenance Release
Fixed:
- #80 - Node sends message content of 'NDEATH'
- #79 - metric timestamp not optional
- #68 - All metrics are now cloned before any modifications.
Added:
- Added support for string timestamps
  
### 2.1.10: Maintenance Release
Fixed:
- #68 - shaddow copy
- Rebirth should ignore alias.

### 2.1.9: Maintenance Release
Fixed:
- Fixed #64 - bdSeq increase on rebirth

### 2.1.8: Maintenance Release
Fixed:
- Fixed NBIRTH on Primary Application state change as reported in #65 

### 2.1.7: Maintenance Release
Fixed:
- Loosen the dependency requirement so that it now works with Node14 / Node-red 2.0. 

### 2.1.2: Maintenance Release
Added:
- Added check to verify DCMD topic is correct. (This should never happen, but just in case)
- 
### 2.1.1: Maintenance Release
Added:
- Added support for unsigned integers

Fixed:
- Issue where old MQTT topic will be used when Devices was renamed.
- Timestamp was not added to historical metric values

### 2.1.0: Maintenance Release
Added:
- Option to buffer when not conected

Fixed:
- Renamed primary SCADA to primary Application per. Sparkplug B. Spec.

### 2.0.1: Maintenance Release
Fixed:
- Dynamic DataSet fix

### 2.0.1: Maintenance Release
Fixed:
- Moved Broker Reconnect to Connection Tab
- Fixed incorrect information in documentation
- Fixed unit failed unit test.

### 2.0.0: Major Release

New:
- Added support for DataSets
- Redesigned Broker configuration UI
- Added support for manual connection of the EoN
- Added connect command for EoN
- Added set_name command for EoN node
- Added set_name for device
- Added set_group for EoN.
- Support for parameter sorting
- Updated all dependencies to newest versions. 

Fixed:
- MQTT In now converts seq from Long to Number
- Timestamps are now automaticly converted from Long to Date
- DCMD commands for the devices using aliases are not converted back to names correctly.
- Mqtt In node will only parse topic in the Sparkplug namespace (MQTT in can now be used for other topics 
than sparkplug B)

### 1.4.1: Maintenance Release

 Fixed:
- bdSeq now acts per v3 spec.

### 1.4.0: Maintenance Release

 New:
- Added Birth Immediately option to allow sending DBirth on start up
- Added support for Sparkplug B V3.0.0 style Primary SCADA STATE 

### 1.3.2: Maintenance Release

 New:
- Added support metric alias


### 1.3.1: Maintenance Release

 New:
- Added support for device command (rebirth and death)

Fixed:
- Fixed minor issue that would make close on node-red redeply timeout.

### 1.3.0: Maintenance Release

 New:
- _mqtt sparkplug device_ added support for metric properties (property sets)

### 1.2.0: Maintenance Release

 Fixed:
- _mqtt sparkplug device_ datatype were not added to UI.


### 1.2.0: Maintenance Release
New:
 - _mqtt sparkplug device_ node now supports dynanic metrics (metrics can be defined via msg.definition)
 
 Fixed:
- _mqtt sparkplug device_ rebirth now sends correct NDEATH before NBIRTH

### 1.1.0: Maintenance Release

New:
 - _mqtt sparkplug in_ and _mqtt sparkplug device_ node now supports compression (DEFLATE and GZIP)
 - _mqtt sparkplug out_ supports topic defined in input message
 - Invalid mesasges to _mqtt sparkplug out_ without metric types, are not caught and a more friendly error message is now shown.

### 1.0.1: Maintenance Release

Fixed:
- Added missing dependency to MQTT that caused issues loading the nodes on some systems. 

### 1.0.0: Major Release

Fixed:
- Null values are now correctly serialized.

New:
- Store Forward when primary SCADA is offline can be enabled
- Added documentation for the *mqtt-sparkplug-broker* configuration node
- Added new *mqtt sparkplug out* node

### 0.0.5: Maintenance Release

Fixed:
 - Updated documentation
 - Standadized how invalid responses are handled
 - Unit tests coverage is now 80%-90%
 - majority of texts are from message catalog (i18n)

New:
 - Added _mqtt sparkplug in_ node (clone of mqtt in with sparkplug decoding)
 - Udated colors and logos of nodes.

### 0.0.4: Maintenance Release

Fixed
 - Removed dead code
 - Updated documentation with Optional Metrics timestamp (#1)
 - Moved more messages to message catalog (internationalization)
 - Support for metrics with NULL values
 - Added this change log
 - MQTT lib buffer functionality is now enabled. This will enable buffering of messages when the node is not connected to a broker (It still need to connect before it starts buffering).
 - started adding unit tests (very limited coverage)

#### 0.0.3: Initial Release

 - First released version. 
