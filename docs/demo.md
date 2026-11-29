# Controlled demonstration

The built-in Condense simulator can generate random coordinates and sensor values. Pause it during this demonstration so its unrelated events do not change the Transform's vehicle context or make the output counts non-reproducible. Resume it only after the controlled run is complete.

The scenario generator uses a separate vehicle ID per scenario:

- `normal`: three plausible journey observations;
- `gps-jump`: a sudden impossible location;
- `delayed`: a newer observation followed by an older one;
- `duplicate`: the exact same event twice;
- `temporary-fuel`: one low-fuel observation that recovers before confirmation;
- `persistent-recovery`: three simultaneous abnormal observations followed by two normal observations.

Dry-run without Kafka:

```bash
python3 simulator/scenarios.py --dry-run
python3 simulator/scenarios.py --dry-run --scenario gps-jump --scenario duplicate
```

After the Transform deployment has been verified, publish to the existing raw topic. Keep the password in the environment rather than in shell history or source files:

```bash
export KAFKA_PASSWORD='supply-securely'
python3 simulator/scenarios.py \
  --topic dalamaa_test \
  --password "$KAFKA_PASSWORD" \
  --scenario normal \
  --scenario gps-jump \
  --scenario delayed \
  --scenario duplicate \
  --scenario temporary-fuel \
  --scenario persistent-recovery
```

The publisher waits for Kafka acknowledgement for every event and logs the actual partition and offset. It does not load-test the cluster. Use `--interval 1` if a slower visual demonstration is useful.
