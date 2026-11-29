export type EventKind = "raw" | "trusted" | "review" | "historical"

export interface LocationPoint {
  lat: number
  lon: number
}

export interface TelemetryPayload {
  vehicleId?: string
  timestamp?: number
  location?: LocationPoint
  speed?: number
  rpm?: number
  fuelLevel?: number
  engineTemp?: number
  tirePressure?: Record<string, number>
  ignition?: string
  streamguard?: {
    eventId?: string
    classification?: string
    eventType?: string
    reasonCodes?: string[]
    explanation?: string
    trustedLocation?: LocationPoint | null
    anomalyStatus?: Record<string, string>
    [key: string]: unknown
  }
  [key: string]: unknown
}

export interface NormalizedEvent {
  id: string
  kind: EventKind
  topic: string
  source: "live" | "captured" | "demo"
  vehicleId: string
  timestamp: number | null
  receivedAt: string
  classification: string
  eventType: string
  reasonCodes: string[]
  explanation: string
  trustedLocation: LocationPoint | null
  anomalyStatus: Record<string, string>
  payload: TelemetryPayload
}

export interface Stats {
  totalEventsProcessed: number
  rawEventCount: number
  trustedEventCount: number
  trustedEventPercentage: number
  eventsRequiringReview: number
  historicalEventCount: number
  classifiedEventCount: number
}

export interface TopicHealth {
  status: "waiting" | "connecting" | "connected" | "error" | "demo"
  group: string
  lastEventAt: string | null
  error: string | null
}

export interface Health {
  mode: "live" | "demo"
  status: "connecting" | "connected" | "error" | "demo"
  dataStatus: "live" | "stale" | "captured" | "demo" | "empty"
  topics: Record<string, TopicHealth>
  lastEventAt: string | null
  liveLastEventAt: string | null
  capturedLastEventAt: string | null
  demoLastEventAt: string | null
  snapshotLoadedAt: string | null
  snapshotEventCount: number
  consumerGroupPrefix: string
}

export interface VehicleSnapshot {
  vehicleId: string
  status: string
  lastSeenAt: string | null
  latestRaw: NormalizedEvent | null
  latestTrusted: NormalizedEvent | null
  latestReview: NormalizedEvent | null
  latestHistorical: NormalizedEvent | null
  recentEvents?: NormalizedEvent[]
}
