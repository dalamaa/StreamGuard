import type { EventKind, Health, NormalizedEvent, Stats, VehicleSnapshot } from "./types"

const API_BASE = (import.meta.env.VITE_API_URL || "http://127.0.0.1:8000").replace(/\/$/, "")

async function getJson<T>(path: string): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`)
  if (!response.ok) {
    throw new Error(`Bridge request failed (${response.status})`)
  }
  return response.json() as Promise<T>
}

export async function fetchSnapshot(): Promise<{
  health: Health
  stats: Stats
  events: NormalizedEvent[]
  vehicles: VehicleSnapshot[]
}> {
  const [health, stats, eventResponse, vehicleResponse] = await Promise.all([
    getJson<Health>("/api/health"),
    getJson<Stats>("/api/stats"),
    getJson<{ events: NormalizedEvent[] }>("/api/events?kind=all&limit=120"),
    getJson<{ vehicles: VehicleSnapshot[] }>("/api/vehicles"),
  ])
  return { health, stats, events: eventResponse.events, vehicles: vehicleResponse.vehicles }
}

export function streamUrl(): string {
  return `${API_BASE}/api/events/stream`
}

export function groupEvents(events: NormalizedEvent[]): Record<EventKind, NormalizedEvent[]> {
  const grouped: Record<EventKind, NormalizedEvent[]> = {
    raw: [],
    trusted: [],
    review: [],
    historical: [],
  }
  for (const event of events) {
    grouped[event.kind].push(event)
  }
  return grouped
}
