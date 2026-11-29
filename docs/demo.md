# StreamGuard — 2–3 minute hackathon demo

## Before recording

1. Confirm the Condense deployment `streamguard-live-v101` is running.
2. Pause the built-in simulator `dalamaa-simulator-test`.
3. Start the live bridge and frontend using the secure commands in the root
   README. Never show or paste the Kafka password.
4. Open the dashboard at `http://127.0.0.1:5173` and confirm the source badge
   says `Live Kafka`, not `DEMO FIXTURES`.
5. Keep the bridge terminal available, but frame the recording on the
   dashboard rather than on credentials or verbose logs.

## Talk track and actions

### 0:00–0:20 — The operator problem

“Fleet operators do not just need telemetry; they need telemetry they can
trust. A duplicate, delayed message, impossible GPS jump or one-off sensor
spike can make a live map and an alerting workflow misleading.”

Point to the dashboard title and the raw-versus-trusted decision surface.

### 0:20–0:45 — Show the trust boundary

“StreamGuard keeps the raw observation visible, lets Condense make the
classification, and shows the resulting trusted state separately. The browser
does not classify anything and never receives Kafka credentials.”

Show the Live Kafka badge, freshness time, metric cards, and side-by-side raw
and trusted panels. Select one vehicle if the roster is populated.

### 0:45–1:20 — Normal and suspicious telemetry

In a second terminal, enter the Kafka password with `read -r -s`, then publish
the normal and GPS-jump scenarios:

```bash
cd /Users/michaeltemmy/PycharmProjects/StreamGuard
printf 'Kafka password: '
read -r -s KAFKA_PASSWORD
printf '\n'
export KAFKA_PASSWORD
python3 simulator/scenarios.py --scenario normal --interval 0.4
python3 simulator/scenarios.py --scenario gps-jump --interval 0.4
```

Return to the dashboard. Point out trusted normal observations, then the
review record whose reason is `GPS_JUMP`. Explain that the dashboard is showing
the actual `dalamaa_review` output from Condense.

### 1:20–1:55 — History is not silently discarded

Publish the duplicate and delayed scenarios:

```bash
python3 simulator/scenarios.py --scenario duplicate --interval 0.4
python3 simulator/scenarios.py --scenario delayed --interval 0.4
```

Open the Historical feed. Show `DUPLICATE_EVENT` and `OUT_OF_ORDER`, then say:
“These messages remain available for audit, but they cannot overwrite current
vehicle state.”

### 1:55–2:30 — Noise versus a persistent problem

Publish the sensor scenarios:

```bash
python3 simulator/scenarios.py --scenario temporary-fuel --interval 0.4
python3 simulator/scenarios.py --scenario persistent-recovery --interval 0.4
unset KAFKA_PASSWORD
```

Show the temporary review and subsequent trusted observation. Then select
`demo-persistent-01` and point to the sensor states, incident confirmation and
recovery messages. Explain that consecutive observations are required before
confirmation and recovery.

### 2:30–2:55 — Close on the architecture

“Condense remains the real-time classification and routing engine. StreamGuard
routes trusted telemetry to `dalamaa_trusted`, review signals to
`dalamaa_review`, and duplicates or delayed records to `dalamaa_history`. The
dashboard is a read-only operational lens over those real outputs.”

End on the output mix, event reasons and vehicle inspection panel.

## Screenshot checklist

- [ ] Browser is at 100% zoom and captured at 1440×900 or 1280×800.
- [ ] `Live Kafka` badge and a recent freshness timestamp are visible.
- [ ] Sidebar and main content meet cleanly with no unexplained horizontal gap.
- [ ] Raw-versus-trusted decision surface is visible above the fold.
- [ ] At least one review reason such as `GPS_JUMP` is visible.
- [ ] Historical feed shows `DUPLICATE_EVENT` or `OUT_OF_ORDER`.
- [ ] Vehicle inspection shows location, speed, temperature, fuel and tyre data.
- [ ] No password, secret, shell history or private infrastructure detail is in
  the frame.
- [ ] If Kafka is unavailable, use a separate clearly labelled fixture capture;
  never label demo fixtures as live.

## Demo recording checklist

- [ ] Pause `dalamaa-simulator-test` before publishing controlled scenarios.
- [ ] Start the bridge before the scenario publisher so all four dashboard
  consumer groups are ready.
- [ ] Confirm the source badge says `Live Kafka`.
- [ ] Use the six scenario names in this order: normal, GPS jump, duplicate,
  delayed, temporary fuel, persistent recovery.
- [ ] Keep narration focused on operator decisions and visible reasons.
- [ ] Do not claim throughput, latency or business-impact numbers that were not
  measured.
- [ ] Mention at-least-once delivery and process-local state in the final
  limitations slide or verbal close.
- [ ] Stop the scenario terminal and unset `KAFKA_PASSWORD` after recording.
