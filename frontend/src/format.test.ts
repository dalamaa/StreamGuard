import { describe, expect, it } from "vitest"
import { groupEvents } from "./api"
import type { NormalizedEvent } from "./types"

const event = (kind: NormalizedEvent["kind"], id: string): NormalizedEvent => ({
  id,
  kind,
  topic: `dalamaa_${kind}`,
  source: "demo",
  vehicleId: "v-1",
  timestamp: 100,
  receivedAt: "2026-11-29T12:00:00Z",
  classification: kind === "raw" ? "RAW" : kind.toUpperCase(),
  eventType: "TELEMETRY",
  reasonCodes: [],
  explanation: "fixture",
  trustedLocation: null,
  anomalyStatus: {},
  payload: { vehicleId: "v-1", timestamp: 100 },
})

describe("dashboard event contract", () => {
  it("keeps each topic lane separate for live and demo events", () => {
    const grouped = groupEvents([event("review", "r1"), event("raw", "raw1"), event("historical", "h1"), event("trusted", "t1")])
    expect(grouped.raw.map((item) => item.id)).toEqual(["raw1"])
    expect(grouped.trusted.map((item) => item.id)).toEqual(["t1"])
    expect(grouped.review.map((item) => item.id)).toEqual(["r1"])
    expect(grouped.historical.map((item) => item.id)).toEqual(["h1"])
  })
})
