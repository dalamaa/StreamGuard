import {
  Activity,
  AlertTriangle,
  ArrowRight,
  CheckCircle2,
  ChevronRight,
  CircleDot,
  Clock3,
  Database,
  Droplet,
  FlaskConical,
  Gauge,
  History,
  Info,
  MapPin,
  Radio,
  RefreshCw,
  Search,
  Server,
  ShieldCheck,
  SignalHigh,
  Thermometer,
  Truck,
  Wifi,
  WifiOff,
  XCircle,
  Zap,
} from "lucide-react"
import { useCallback, useEffect, useMemo, useState } from "react"
import { fetchSnapshot, groupEvents, streamUrl } from "./api"
import type { EventKind, Health, LocationPoint, NormalizedEvent, Stats, TelemetryPayload, VehicleSnapshot } from "./types"

const EMPTY_STATS: Stats = {
  totalEventsProcessed: 0,
  rawEventCount: 0,
  trustedEventCount: 0,
  trustedEventPercentage: 0,
  eventsRequiringReview: 0,
  historicalEventCount: 0,
  classifiedEventCount: 0,
}

const EMPTY_EVENTS: Record<EventKind, NormalizedEvent[]> = {
  raw: [],
  trusted: [],
  review: [],
  historical: [],
}

const FEED_LABELS: Record<EventKind, string> = {
  raw: "Raw input",
  trusted: "Trusted",
  review: "Needs review",
  historical: "Historical",
}

type View = "overview" | "events" | "vehicles"

const VIEW_META: Record<View, { label: string; eyebrow: string; title: string }> = {
  overview: { label: "Overview", eyebrow: "Fleet operations / data assurance", title: "Telemetry you can trust." },
  events: { label: "Event stream", eyebrow: "Live decisions / explainable output", title: "Every decision, accounted for." },
  vehicles: { label: "Vehicles", eyebrow: "Fleet context / vehicle inspection", title: "Know the state behind the signal." },
}

const VIEW_ICONS: Record<View, React.ReactNode> = {
  overview: <Activity size={16} />,
  events: <Radio size={16} />,
  vehicles: <Truck size={16} />,
}

function numberValue(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null
}

function formatNumber(value: unknown, digits = 1): string {
  const number = numberValue(value)
  return number === null ? "—" : number.toFixed(digits)
}

function formatTimestamp(timestamp: number | null): string {
  if (timestamp === null) return "No timestamp"
  return new Intl.DateTimeFormat("en", { hour: "2-digit", minute: "2-digit", second: "2-digit" }).format(timestamp * 1000)
}

function formatReceivedAt(value: string | null): string {
  if (!value) return "No signal yet"
  const seconds = Math.max(0, Math.round((Date.now() - new Date(value).getTime()) / 1000))
  if (seconds < 5) return "just now"
  if (seconds < 60) return `${seconds}s ago`
  return `${Math.floor(seconds / 60)}m ago`
}

function locationText(location: LocationPoint | null | undefined): string {
  if (!location) return "Location unavailable"
  return `${location.lat.toFixed(4)}, ${location.lon.toFixed(4)}`
}

function payloadValue(payload: TelemetryPayload | undefined, key: keyof TelemetryPayload): unknown {
  return payload?.[key]
}

function statusTone(event: NormalizedEvent | null | undefined): string {
  if (!event) return "neutral"
  if (event.classification === "TRUSTED") return "trusted"
  if (event.classification === "REVIEW") return "review"
  if (event.classification === "HISTORICAL" || event.classification === "DUPLICATE") return "historical"
  return "raw"
}

function eventDescription(event: NormalizedEvent): string {
  return event.kind === "raw"
    ? "Raw observation received; output correlation is shown when available."
    : event.explanation
}

function sourceLabel(source: NormalizedEvent["source"]): string {
  if (source === "captured") return "Previously captured"
  if (source === "demo") return "Demo fixture"
  return "Live telemetry"
}

function sourceModeLabel(mode: Health["dataStatus"]): string {
  if (mode === "captured") return "Captured snapshot"
  if (mode === "stale") return "Stale live feed"
  if (mode === "demo") return "Demo fixtures"
  if (mode === "empty") return "Awaiting telemetry"
  return "Live telemetry"
}

function matchedOutput(raw: NormalizedEvent | null | undefined, events: NormalizedEvent[]): NormalizedEvent | null {
  if (!raw || raw.timestamp === null) return null
  const candidates = events.filter((event) => event.kind !== "raw" && event.vehicleId === raw.vehicleId && event.timestamp === raw.timestamp)
  const telemetry = candidates.filter((event) => event.eventType === "TELEMETRY")
  const pool = telemetry.length ? telemetry : candidates
  const unique = [...new Map(pool.map((event) => [event.id, event])).values()]
  return unique.length === 1 ? unique[0] : null
}

function App() {
  const [activeView, setActiveView] = useState<View>("overview")
  const [health, setHealth] = useState<Health | null>(null)
  const [stats, setStats] = useState<Stats>(EMPTY_STATS)
  const [events, setEvents] = useState<Record<EventKind, NormalizedEvent[]>>(EMPTY_EVENTS)
  const [vehicles, setVehicles] = useState<VehicleSnapshot[]>([])
  const [selectedVehicleId, setSelectedVehicleId] = useState<string | null>(null)
  const [selectedEventId, setSelectedEventId] = useState<string | null>(null)
  const [activeFeed, setActiveFeed] = useState<EventKind>("raw")
  const [search, setSearch] = useState("")
  const [connection, setConnection] = useState<"loading" | "connected" | "disconnected" | "error">("loading")
  const [error, setError] = useState<string | null>(null)

  const refresh = useCallback(async () => {
    try {
      const snapshot = await fetchSnapshot()
      setHealth(snapshot.health)
      setStats(snapshot.stats)
      setEvents(groupEvents(snapshot.events))
      setVehicles(snapshot.vehicles)
      setConnection(snapshot.health.status === "error" ? "error" : "connected")
      setError(null)
      setSelectedVehicleId((current) => current || snapshot.vehicles[0]?.vehicleId || null)
    } catch (requestError) {
      setConnection("error")
      setError(requestError instanceof Error ? requestError.message : "Bridge unavailable")
    }
  }, [])

  useEffect(() => {
    void refresh()
    const refreshTimer = window.setInterval(() => void refresh(), 8000)
    return () => window.clearInterval(refreshTimer)
  }, [refresh])

  useEffect(() => {
    const source = new EventSource(streamUrl())
    source.onopen = () => setConnection("connected")
    source.onmessage = (message) => {
      try {
        const event = JSON.parse(message.data) as NormalizedEvent
        setEvents((current) => ({
          ...current,
          [event.kind]: [event, ...current[event.kind].filter((item) => item.id !== event.id)].slice(0, 80),
        }))
        setSelectedVehicleId((current) => current || event.vehicleId)
      } catch {
        setError("The bridge sent an unreadable event")
      }
    }
    source.onerror = () => setConnection("disconnected")
    return () => source.close()
  }, [])

  const allEvents = useMemo(() => Object.values(events).flat().sort((a, b) => b.receivedAt.localeCompare(a.receivedAt)), [events])
  const selectedVehicle = vehicles.find((vehicle) => vehicle.vehicleId === selectedVehicleId) || null
  const selectedEvents = allEvents.filter((event) => event.vehicleId === selectedVehicleId)
  const selectedEvent = allEvents.find((event) => event.id === selectedEventId) || null
  const filteredFeed = events[activeFeed].filter((event) => {
    const needle = search.trim().toLowerCase()
    return !needle || event.vehicleId.toLowerCase().includes(needle) || event.reasonCodes.join(" ").toLowerCase().includes(needle)
  })
  const sourceMode = health?.dataStatus || (health?.mode === "demo" ? "demo" : "empty")
  const sourceLabelText = sourceModeLabel(sourceMode)
  const freshnessAt = sourceMode === "captured" ? health?.capturedLastEventAt : health?.liveLastEventAt
  const latestRaw = selectedVehicle?.latestRaw
  const latestTrusted = selectedVehicle?.latestTrusted
  const latestDecision = matchedOutput(latestRaw, selectedEvents)
  const controlledScenarioMode = sourceMode === "live" && vehicles.some((vehicle) => vehicle.vehicleId.startsWith("demo-"))
  const viewMeta = VIEW_META[activeView]

  return (
    <div className="app-shell">
      <a className="skip-link" href="#main-content">Skip to dashboard</a>
      <aside className="sidebar" aria-label="Primary navigation">
        <div className="brand-lockup">
          <div className="brand-mark" aria-hidden="true"><ShieldCheck size={20} strokeWidth={2.2} /></div>
          <div><strong>StreamGuard</strong><span>mobility assurance</span><small>telemetry trust layer</small></div>
        </div>

        <div className="rail-section">
          <span className="rail-label">Workspace</span>
          <nav className="rail-nav">
            {(Object.keys(VIEW_META) as View[]).map((view) => <button key={view} type="button" className={`rail-link ${activeView === view ? "active" : ""}`} aria-current={activeView === view ? "page" : undefined} onClick={() => setActiveView(view)}>{VIEW_ICONS[view]}{VIEW_META[view].label}</button>)}
          </nav>
        </div>

        <div className="rail-status">
          <div className="rail-status-icon"><SignalHigh size={16} /></div>
          <div>
            <span>Bridge status</span>
            <strong className={`status-text ${connection}`}>{connection === "connected" ? "Receiving" : connection}</strong>
          </div>
        </div>
        <div className="sidebar-footer">
          <span>Data source</span>
          <strong>{sourceMode === "demo" ? "Fixture lane" : sourceMode === "captured" ? "Captured snapshot" : "Kafka topics"}</strong>
        </div>
      </aside>

      <main id="main-content" className="main-content">
        <header className="topbar">
          <div>
            <p className="eyebrow">{viewMeta.eyebrow}</p>
            <h1>{viewMeta.title}</h1>
          </div>
          <div className="topbar-actions">
            <div className={`source-pill ${sourceMode}`} role="status" aria-live="polite">
              {sourceMode === "live" ? <Wifi size={14} /> : sourceMode === "demo" ? <Info size={14} /> : <Clock3 size={14} />}
              <span>{sourceLabelText}</span>
              <i className="status-dot" />
            </div>
            <div className="freshness-pill"><Clock3 size={14} /><span>{formatReceivedAt(freshnessAt || null)}</span></div>
            <button className="icon-button" onClick={() => void refresh()} aria-label="Refresh dashboard" title="Refresh dashboard"><RefreshCw size={17} /></button>
          </div>
        </header>

        {sourceMode === "demo" && (
          <div className="demo-banner demo"><Info size={16} /><span><strong>DEMO FIXTURES</strong> — synthetic observations are shown for continuity. They are not Kafka telemetry.</span></div>
        )}
        {sourceMode === "captured" && (
          <div className="demo-banner captured"><History size={16} /><span><strong>CAPTURED SNAPSHOT</strong> — previously observed telemetry is retained locally because no current live event has arrived. Freshness is based on the original receipt time.</span></div>
        )}
        {sourceMode === "stale" && (
          <div className="demo-banner stale"><Clock3 size={16} /><span><strong>STALE LIVE FEED</strong> — Kafka consumers are connected, but the last live telemetry is older than the freshness threshold.</span></div>
        )}
        {sourceMode === "empty" && (
          <div className="demo-banner empty"><Info size={16} /><span><strong>AWAITING TELEMETRY</strong> — the bridge is ready, but no live or previously captured records are available yet.</span></div>
        )}
        {error && (
          <div className="error-banner"><WifiOff size={16} /><span>{error}. Start the bridge or check its server-side Kafka connection.</span></div>
        )}

        {controlledScenarioMode && (
          <div className="scenario-banner"><FlaskConical size={16} /><span><strong>CONTROLLED LIVE INPUTS</strong> — `demo-*` vehicle IDs are synthetic test inputs processed through live Condense and Kafka, not frontend fixtures.</span></div>
        )}

        {activeView === "overview" && <>
          <section className="metric-grid" aria-label="Fleet assurance summary">
            <MetricCard icon={<Database size={17} />} label="Events processed" value={stats.totalEventsProcessed.toLocaleString()} detail="raw observations ingested" tone="blue" />
            <MetricCard icon={<ShieldCheck size={17} />} label="Trusted output rate" value={`${stats.trustedEventPercentage.toFixed(1)}%`} detail={`${stats.trustedEventCount.toLocaleString()} of ${stats.classifiedEventCount.toLocaleString()} classified output records`} tone="teal" />
            <MetricCard icon={<AlertTriangle size={17} />} label="Needs review" value={stats.eventsRequiringReview.toLocaleString()} detail="observed output records with reasons" tone="amber" />
            <MetricCard icon={<History size={17} />} label="Historical" value={stats.historicalEventCount.toLocaleString()} detail="duplicates + delayed events" tone="slate" />
          </section>

          <section className="panel trust-stage" aria-labelledby="trust-stage-heading">
          <div className="section-header">
            <div><p className="section-kicker">Decision surface</p><h2 id="trust-stage-heading">Raw signal → trusted state</h2><p className="section-copy">See the observation that arrived, the decision StreamGuard made, and the state operators can act on.</p></div>
            <div className="vehicle-select-wrap"><label htmlFor="vehicle-select">Inspect vehicle</label><select id="vehicle-select" value={selectedVehicleId || ""} onChange={(event) => setSelectedVehicleId(event.target.value || null)}><option value="">Select a vehicle</option>{vehicles.map((vehicle) => <option key={vehicle.vehicleId} value={vehicle.vehicleId}>{vehicle.vehicleId}</option>)}</select></div>
          </div>
          <div className="trust-grid">
            <SnapshotCard variant="raw" event={latestRaw} />
            <DecisionSpine event={latestDecision} hasRaw={Boolean(latestRaw)} />
            <SnapshotCard variant="trusted" event={latestTrusted} />
          </div>
          </section>

          <section className="analysis-grid">
          <section className="panel status-panel" aria-labelledby="status-heading">
            <div className="section-header compact"><div><p className="section-kicker">Output mix</p><h2 id="status-heading">Where the data landed</h2></div><span className="tiny-note">classified outputs</span></div>
            <OutcomeBar stats={stats} />
            <div className="outcome-legend"><LegendItem label="Trusted" value={stats.trustedEventCount} tone="teal" /><LegendItem label="Review" value={stats.eventsRequiringReview} tone="amber" /><LegendItem label="Historical" value={stats.historicalEventCount} tone="slate" /></div>
            <div className="chart-note"><Info size={14} />Trusted percentage uses observed classified output records, not unique inputs or frontend fixtures.</div>
          </section>
          <section className="panel signal-panel" aria-labelledby="signal-heading">
            <div className="section-header compact"><div><p className="section-kicker">Vehicle telemetry</p><h2 id="signal-heading">Signal consistency</h2></div><span className="tiny-note">{selectedVehicleId || "No vehicle selected"}</span></div>
            <TelemetryChart events={selectedEvents} />
          </section>
          </section>
        </>}

        {activeView === "events" && <section className="panel feed-panel view-panel" aria-labelledby="feed-heading">
          <div className="section-header feed-header"><div><p className="section-kicker">Live event stream</p><h2 id="feed-heading">Every decision stays explainable</h2><p className="section-copy">Raw observations remain visible beside the outputs they produced.</p></div><div className="feed-search"><Search size={16} /><input value={search} onChange={(event) => setSearch(event.target.value)} placeholder="Filter vehicle or reason" aria-label="Filter events" /></div></div>
          <div className="feed-tabs" role="tablist" aria-label="Event feeds">{(Object.keys(FEED_LABELS) as EventKind[]).map((kind) => <button key={kind} role="tab" aria-selected={activeFeed === kind} className={`feed-tab ${activeFeed === kind ? "selected" : ""}`} onClick={() => setActiveFeed(kind)}>{FEED_LABELS[kind]}<span>{events[kind].length}</span></button>)}</div>
          <div className="event-list" role="tabpanel">
            {filteredFeed.length === 0 ? <EmptyState title={connection === "loading" ? "Connecting to the bridge" : "No events in this lane"} detail={connection === "loading" ? "The first observation will appear here." : "Try another feed or clear the filter."} /> : filteredFeed.slice(0, 10).map((event) => <EventRow key={`${event.kind}-${event.id}`} event={event} onSelect={() => { setSelectedEventId(event.id); setSelectedVehicleId(event.vehicleId) }} />)}
          </div>
          {selectedEvent && <EventInspection event={selectedEvent} />}
        </section>}

        {activeView === "vehicles" && <section className="vehicle-layout view-panel">
          <section className="panel vehicle-panel" aria-labelledby="vehicle-heading">
            <div className="section-header compact"><div><p className="section-kicker">Fleet roster</p><h2 id="vehicle-heading">Vehicles in the stream</h2></div><span className="tiny-note">{vehicles.length} observed</span></div>
            <div className="vehicle-list">{vehicles.length === 0 ? <EmptyState title="No vehicles observed" detail="Vehicles appear after the bridge receives telemetry." /> : vehicles.map((vehicle) => <VehicleRow key={vehicle.vehicleId} vehicle={vehicle} selected={selectedVehicleId === vehicle.vehicleId} onSelect={() => setSelectedVehicleId(vehicle.vehicleId)} />)}</div>
          </section>
          <section className="panel inspection-panel" aria-labelledby="inspection-heading">
            <div className="section-header compact"><div><p className="section-kicker">Inspection</p><h2 id="inspection-heading">{selectedVehicleId || "Select a vehicle"}</h2></div>{selectedVehicle && <StatusBadge label={selectedVehicle.status} tone={statusTone(selectedVehicle.latestReview || selectedVehicle.latestTrusted)} />}</div>
            {selectedVehicle ? <VehicleInspection vehicle={selectedVehicle} events={selectedEvents} /> : <EmptyState title="Choose a vehicle" detail="Use the selector above or a roster row to inspect its telemetry." />}
          </section>
        </section>}

        <footer className="page-footer"><span>StreamGuard dashboard</span><span>Condense remains the classification engine</span><span>Bridge groups use the `dalamaa_` prefix</span></footer>
      </main>
    </div>
  )
}

function MetricCard({ icon, label, value, detail, tone }: { icon: React.ReactNode; label: string; value: string; detail: string; tone: string }) {
  return <article className={`metric-card ${tone}`}><div className="metric-top"><span className="metric-icon">{icon}</span><span className="metric-label">{label}</span></div><strong className="metric-value">{value}</strong><span className="metric-detail">{detail}</span></article>
}

function SnapshotCard({ variant, event }: { variant: "raw" | "trusted"; event: NormalizedEvent | null | undefined }) {
  const payload = event?.payload
  const trustedLocation = event?.trustedLocation || (payload?.location as LocationPoint | undefined)
  return <article className={`snapshot-card ${variant}`}>
    <div className="snapshot-header"><div className="snapshot-title"><span className="snapshot-mark">{variant === "raw" ? <Radio size={15} /> : <ShieldCheck size={15} />}</span><div><span className="snapshot-kicker">{variant === "raw" ? "Input observation" : "Safe current state"}</span><h3>{variant === "raw" ? "Raw telemetry" : "Trusted telemetry"}</h3></div></div><StatusBadge label={event?.classification || "WAITING"} tone={variant === "raw" ? "raw" : "trusted"} /></div>
    {event ? <><div className="snapshot-location"><MapPin size={14} /><span>{locationText(trustedLocation)}</span><span className="timestamp">{formatTimestamp(event.timestamp)}</span></div><div className="snapshot-values"><DataValue label="Speed" value={`${formatNumber(payloadValue(payload, "speed"), 0)} km/h`} /><DataValue label="Fuel" value={`${formatNumber(payloadValue(payload, "fuelLevel"), 0)}%`} /><DataValue label="Engine" value={`${formatNumber(payloadValue(payload, "engineTemp"), 0)}°C`} /><DataValue label="RPM" value={formatNumber(payloadValue(payload, "rpm"), 0)} /></div><div className="snapshot-footer"><span>{sourceLabel(event.source)} · {variant === "raw" ? "Received" : "Last accepted"} {formatReceivedAt(event.receivedAt)}</span><code>{event.id.slice(0, 18)}</code></div></> : <EmptyState title={variant === "raw" ? "Waiting for raw input" : "No trusted state yet"} detail={variant === "raw" ? "The bridge has not observed this vehicle." : "A trusted output will appear after classification."} compact />}
  </article>
}

function DecisionSpine({ event, hasRaw }: { event: NormalizedEvent | null | undefined; hasRaw: boolean }) {
  const waitingCopy = hasRaw
    ? "No unique output matches this vehicle and timestamp yet."
    : "Select a vehicle with a raw observation to inspect its output match."
  return <div className="decision-spine" aria-label="StreamGuard decision trace"><div className="spine-line" /><div className="decision-core"><div className={`decision-icon ${event ? "active" : ""}`}>{event?.classification === "TRUSTED" ? <CheckCircle2 size={17} /> : event ? <AlertTriangle size={17} /> : <CircleDot size={17} />}</div><span className="decision-label">StreamGuard</span><strong>{event ? event.classification : "No matched output"}</strong><span className="decision-arrow"><ArrowRight size={18} /></span></div><div className="decision-reason">{event ? <><strong>{event.reasonCodes.join(" · ") || "No review reason"}</strong><span>{event.explanation}</span></> : <span>{waitingCopy}</span>}</div></div>
}

function DataValue({ label, value }: { label: string; value: string }) {
  return <div className="data-value"><span>{label}</span><strong>{value}</strong></div>
}

function StatusBadge({ label, tone }: { label: string; tone: string }) {
  return <span className={`status-badge ${tone}`}>{label}</span>
}

function OutcomeBar({ stats }: { stats: Stats }) {
  const total = Math.max(stats.classifiedEventCount, 1)
  return <div className="outcome-bar" aria-label={`${stats.trustedEventCount} trusted, ${stats.eventsRequiringReview} review, ${stats.historicalEventCount} historical`}><span className="outcome-segment trusted" style={{ width: `${(stats.trustedEventCount / total) * 100}%` }} /><span className="outcome-segment review" style={{ width: `${(stats.eventsRequiringReview / total) * 100}%` }} /><span className="outcome-segment historical" style={{ width: `${(stats.historicalEventCount / total) * 100}%` }} /></div>
}

function LegendItem({ label, value, tone }: { label: string; value: number; tone: string }) {
  return <div className="legend-item"><i className={`legend-dot ${tone}`} /><span>{label}</span><strong>{value.toLocaleString()}</strong></div>
}

function TelemetryChart({ events }: { events: NormalizedEvent[] }) {
  const points = events.filter((event) => event.kind === "raw" || event.kind === "trusted").slice(0, 10).reverse()
  if (!points.length) return <EmptyState title="No telemetry curve yet" detail="Select a vehicle with at least one raw or trusted event." />
  const speeds = points.map((event) => numberValue(event.payload.speed) || 0)
  const temps = points.map((event) => numberValue(event.payload.engineTemp) || 0)
  const max = Math.max(120, ...speeds, ...temps)
  const makePoints = (values: number[]) => values.map((value, index) => `${(index / Math.max(values.length - 1, 1)) * 100},${98 - (value / max) * 80}`).join(" ")
  return <div className="telemetry-chart"><div className="chart-legend"><span><i className="legend-dot teal" />speed / km/h</span><span><i className="legend-dot amber" />engine / °C</span></div><svg viewBox="0 0 100 100" preserveAspectRatio="none" role="img" aria-label="Speed and engine temperature trend"><line x1="0" y1="18" x2="100" y2="18" /><line x1="0" y1="58" x2="100" y2="58" /><line x1="0" y1="98" x2="100" y2="98" /><polyline className="chart-line speed" points={makePoints(speeds)} /><polyline className="chart-line temperature" points={makePoints(temps)} /></svg><div className="chart-axis"><span>{points[0] ? formatTimestamp(points[0].timestamp) : ""}</span><span>{points[points.length - 1] ? formatTimestamp(points[points.length - 1].timestamp) : ""}</span></div></div>
}

function EventRow({ event, onSelect }: { event: NormalizedEvent; onSelect: () => void }) {
  const icon = event.classification === "TRUSTED" ? <CheckCircle2 size={16} /> : event.kind === "historical" ? <History size={16} /> : event.classification === "REVIEW" ? <AlertTriangle size={16} /> : <Radio size={16} />
  return <button className="event-row" onClick={onSelect}><span className={`event-icon ${statusTone(event)}`}>{icon}</span><span className="event-main"><strong>{event.vehicleId}</strong><span>{eventDescription(event)}</span><span className={`event-source-label ${event.source}`}>{sourceLabel(event.source)}</span></span><span className="event-reason">{event.reasonCodes.length ? event.reasonCodes.join(", ") : event.kind === "raw" ? "Raw observation" : event.classification}</span><span className="event-time">{formatReceivedAt(event.receivedAt)}</span><ChevronRight size={15} className="event-chevron" /></button>
}

function EventInspection({ event }: { event: NormalizedEvent }) {
  const reason = event.reasonCodes.length
    ? event.reasonCodes.join(" · ")
    : event.kind === "raw"
      ? "No classification attached to raw input"
      : "No reason attached"
  return <div className="event-inspection" aria-label="Selected event inspection"><div className="event-inspection-header"><div><p className="section-kicker">Selected event</p><h3>{event.vehicleId}</h3></div><StatusBadge label={event.classification} tone={statusTone(event)} /></div><div className="event-inspection-grid"><div><span>Topic</span><strong>{event.topic}</strong></div><div><span>Lane</span><strong>{event.kind}</strong></div><div><span>Source</span><strong>{sourceLabel(event.source)}</strong></div><div><span>Event type</span><strong>{event.eventType}</strong></div><div><span>Reason</span><strong>{reason}</strong></div></div><p className="event-inspection-copy">{eventDescription(event)}</p></div>
}

function VehicleRow({ vehicle, selected, onSelect }: { vehicle: VehicleSnapshot; selected: boolean; onSelect: () => void }) {
  return <button className={`vehicle-row ${selected ? "selected" : ""}`} onClick={onSelect}><span className="vehicle-avatar"><Truck size={16} /></span><span className="vehicle-row-main"><strong>{vehicle.vehicleId}</strong><span>{formatReceivedAt(vehicle.lastSeenAt)}</span></span><StatusBadge label={vehicle.status} tone={vehicle.status === "REVIEW" ? "review" : "trusted"} /><ChevronRight size={15} /></button>
}

function VehicleInspection({ vehicle, events }: { vehicle: VehicleSnapshot; events: NormalizedEvent[] }) {
  const raw = vehicle.latestRaw?.payload
  const latest = vehicle.latestReview || vehicle.latestTrusted || vehicle.latestRaw
  const pressure = raw?.tirePressure || {}
  const anomalyStatus = latest?.anomalyStatus || {}
  return <div className="inspection-content"><div className="inspection-location"><div className="map-grid"><MapPin size={22} /><span>last reported position</span><strong>{locationText(vehicle.latestTrusted?.trustedLocation || vehicle.latestRaw?.payload.location)}</strong></div><div className="inspection-updated"><span>last observed</span><strong>{formatReceivedAt(vehicle.lastSeenAt)}</strong></div></div><div className="inspection-sensors"><SensorReadout icon={<Gauge size={15} />} label="Speed" value={`${formatNumber(raw?.speed, 0)} km/h`} /><SensorReadout icon={<Droplet size={15} />} label="Fuel" value={`${formatNumber(raw?.fuelLevel, 0)}%`} /><SensorReadout icon={<Thermometer size={15} />} label="Engine" value={`${formatNumber(raw?.engineTemp, 0)}°C`} /><SensorReadout icon={<Zap size={15} />} label="Tyres" value={`${formatNumber(pressure.frontLeft, 0)} PSI`} /></div><div className="inspection-footer"><div><span className="inspection-label">Anomaly state</span><div className="anomaly-list">{Object.keys(anomalyStatus).length ? Object.entries(anomalyStatus).map(([key, value]) => <span key={key} className={`anomaly-chip ${value}`}><i />{key.replace(/_/g, " ")} · {value}</span>) : <span className="muted">No anomaly state attached</span>}</div></div><span className="inspection-events"><Activity size={14} />{events.length} recent records</span></div></div>
}

function SensorReadout({ icon, label, value }: { icon: React.ReactNode; label: string; value: string }) {
  return <div className="sensor-readout"><span className="sensor-icon">{icon}</span><span>{label}</span><strong>{value}</strong></div>
}

function EmptyState({ title, detail, compact = false }: { title: string; detail: string; compact?: boolean }) {
  return <div className={`empty-state ${compact ? "compact" : ""}`}><CircleDot size={compact ? 16 : 22} /><strong>{title}</strong><span>{detail}</span></div>
}

export default App
