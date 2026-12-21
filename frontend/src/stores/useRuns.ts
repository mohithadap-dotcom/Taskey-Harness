import { create } from 'zustand'
import { api, ApiError, problem, profileRequired } from '../services/api'
import { EventStream } from '../services/socket'
import type {
  Agent,
  AgentStatus,
  AppEvent,
  CheckoutRequest,
  CheckoutRun,
  Goal,
  OlostepCall,
  Trip,
  TripPrefs,
} from '../types/contract'

/**
 * Runs that are not the single hotel task: trip plans, real checkouts, and
 * the one-off flight/train searches. Everything here comes from the backend's
 * snapshots and event streams — nothing is synthesised.
 */

export type RunKind = 'goal' | 'trip' | 'checkout' | 'stay' | 'search'
export type FeedItem = AppEvent & { run: RunKind; runId: string; label?: string }

const TRIP_KEY = 'taskey.trip_id'
const TERMINAL_CHECKOUT = new Set(['at_payment', 'failed', 'stopped'])

interface RunsState {
  goalId: string | null
  goal: Goal | null
  goalError: string
  /** Local time the current confirmation was first seen — fallback for the countdown. */
  confirmSeen: Record<string, number>

  tripId: string | null
  trip: Trip | null
  tripError: string
  tripPrefs: TripPrefs | null
  /** Per-agent event log for trip agents (leg_0, stay_1, …). */
  tripLog: Record<string, AppEvent[]>

  checkouts: Record<string, CheckoutRun>
  checkoutOrder: string[]
  checkoutLabels: Record<string, string>
  checkoutErrors: Record<string, string>
  activeCheckout: string | null
  checkoutOpen: boolean
  /** Label of the item whose checkout is being requested right now. */
  starting: string | null
  startError: string

  feed: FeedItem[]
  calls: OlostepCall[]

  profileOpen: boolean
  profileReason: 'settings' | 'checkout'
}

export const useRuns = create<RunsState>(() => ({
  goalId: null,
  goal: null,
  goalError: '',
  confirmSeen: {},
  tripId: null,
  trip: null,
  tripError: '',
  tripPrefs: null,
  tripLog: {},
  checkouts: {},
  checkoutOrder: [],
  checkoutLabels: {},
  checkoutErrors: {},
  activeCheckout: null,
  checkoutOpen: false,
  starting: null,
  startError: '',
  feed: [],
  calls: [],
  profileOpen: false,
  profileReason: 'settings',
}))

const set = useRuns.setState
const get = useRuns.getState

/* ------------------------------------------------------------------ feed */

function pushFeed(e: AppEvent, run: RunKind, runId: string, label?: string) {
  set((s) => ({ feed: [...s.feed, { ...e, run, runId, label }].slice(-300) }))
  if (e.event_type === 'olostep_call' && e.data && (e.data as { call_id?: string }).call_id) {
    recordCall(e.data as unknown as OlostepCall, false)
  }
}

/** Olostep calls made outside the hotel task (search, trip legs, stay searches). */
export function recordCall(call: OlostepCall, feed = true, label?: string) {
  if (!call?.call_id || get().calls.some((c) => c.call_id === call.call_id)) return
  set((s) => ({ calls: [...s.calls, call].slice(-200) }))
  if (feed) {
    pushFeed(
      {
        task_id: 'search',
        event_type: 'olostep_call',
        message: `${call.cached ? 'Cached' : 'Live'} ${call.mode} · ${call.target_url}`,
        timestamp: call.started_at,
        agent_name: 'Olostep',
      },
      'search',
      'search',
      label,
    )
  }
}

/* ------------------------------------------------------------------ profile */

let afterProfile: (() => void) | null = null

export function openProfile(reason: 'settings' | 'checkout' = 'settings', then?: () => void) {
  afterProfile = then ?? null
  set({ profileOpen: true, profileReason: reason })
}

export function closeProfile(saved: boolean) {
  const next = afterProfile
  afterProfile = null
  set({ profileOpen: false })
  if (saved && next) next()
}

/** True when a profile is known to be missing (checked before asking the backend to book). */
async function profileMissing() {
  try {
    return !(await api.profile()).configured
  } catch {
    return false // let the booking call itself decide (it answers 409 if needed)
  }
}

/** Run an action that may need a traveller profile; without one, open the form first, then retry. */
export async function withProfile<T>(action: () => Promise<T>): Promise<T | undefined> {
  if (await profileMissing()) {
    openProfile('checkout', () => void withProfile(action))
    return undefined
  }
  try {
    return await action()
  } catch (e) {
    if (profileRequired(e)) {
      openProfile('checkout', () => void withProfile(action))
      return undefined
    }
    throw e
  }
}

/* ------------------------------------------------------------------ checkout */

const checkoutTimers = new Map<string, ReturnType<typeof setTimeout>>()
const checkoutStreams = new Map<string, EventStream>()

async function pullCheckout(id: string) {
  const t = checkoutTimers.get(id)
  if (t) clearTimeout(t)
  checkoutTimers.delete(id)
  let delay = 1500
  try {
    const raw = await api.checkout(id)
    // Defaults only for missing collections/flags — never invents a state or price.
    const run: CheckoutRun = {
      ...raw,
      provider: raw.provider ?? '',
      message: raw.message ?? '',
      steps: raw.steps ?? [],
      filled_fields: raw.filled_fields ?? [],
      screenshots: raw.screenshots ?? [],
      payment_submitted: raw.payment_submitted === true,
      reservation_created: raw.reservation_created === true,
    }
    set((s) => ({
      checkouts: { ...s.checkouts, [id]: run },
      checkoutErrors: { ...s.checkoutErrors, [id]: '' },
    }))
    if (TERMINAL_CHECKOUT.has(run.state)) {
      // Final snapshot taken; the event stream can close.
      checkoutStreams.get(id)?.stop()
      checkoutStreams.delete(id)
      return
    }
    if (run.state === 'needs_user') delay = 3500
  } catch (e) {
    set((s) => ({
      checkoutErrors: {
        ...s.checkoutErrors,
        [id]: problem(e, 'Taskey lost contact with the checkout. Retrying…'),
      },
    }))
    delay = 4000
  }
  if (get().checkouts[id] || get().checkoutOrder.includes(id)) {
    checkoutTimers.set(id, setTimeout(() => void pullCheckout(id), delay))
  }
}

let checkoutDebounce: ReturnType<typeof setTimeout> | null = null

/** Follow a checkout run by id (from POST /api/checkout or a task's approve). */
export function trackCheckout(id: string, opts: { open?: boolean; label?: string } = {}) {
  set((s) => ({
    checkoutOrder: s.checkoutOrder.includes(id) ? s.checkoutOrder : [...s.checkoutOrder, id],
    checkoutLabels: opts.label ? { ...s.checkoutLabels, [id]: opts.label } : s.checkoutLabels,
    activeCheckout: opts.open === false && s.activeCheckout ? s.activeCheckout : id,
    checkoutOpen: opts.open ?? s.checkoutOpen,
  }))
  if (!checkoutStreams.has(id)) {
    checkoutStreams.set(
      id,
      new EventStream(id, {
        maxAttempts: 4,
        onEvent: (e) => {
          pushFeed(e, 'checkout', id, get().checkoutLabels[id])
          if (checkoutDebounce) clearTimeout(checkoutDebounce)
          checkoutDebounce = setTimeout(() => void pullCheckout(id), 250)
        },
      }).start(),
    )
  }
  if (!checkoutTimers.has(id)) void pullCheckout(id)
}

/** POST /api/checkout. Opens the profile form first when the backend asks for one. */
export async function startCheckout(body: CheckoutRequest, label: string) {
  if (get().starting) return
  set({ starting: label, startError: '' })
  if (await profileMissing()) {
    set({ starting: null })
    openProfile('checkout', () => void startCheckout(body, label))
    return
  }
  try {
    const res = await api.startCheckout(body)
    trackCheckout(res.checkout_id, { open: true, label })
  } catch (e) {
    if (profileRequired(e)) {
      openProfile('checkout', () => void startCheckout(body, label))
    } else {
      set({
        startError: problem(e, 'Taskey could not reach its local service, so no checkout was started.'),
        checkoutOpen: true,
        activeCheckout: null,
      })
    }
  } finally {
    set({ starting: null })
  }
}

export async function stopCheckout(id: string) {
  try {
    await api.stopCheckout(id)
  } catch (e) {
    set((s) => ({
      checkoutErrors: {
        ...s.checkoutErrors,
        [id]: problem(e, 'Stop was not confirmed. Automation may still be running — press Stop again.'),
      },
    }))
  }
  void pullCheckout(id)
}

export function showCheckout(id: string | null, open = true) {
  set({ activeCheckout: id, checkoutOpen: open, startError: '' })
}

/* ------------------------------------------------------------------ trip */

let tripTimer: ReturnType<typeof setTimeout> | null = null
let tripStream: EventStream | null = null
let tripDebounce: ReturnType<typeof setTimeout> | null = null
const stayStreams = new Map<string, EventStream>()

function tripSettled(t: Trip) {
  if (t.state === 'failed') return true
  if (t.state !== 'ready') return false
  return ![...t.legs.map((l) => l.status), ...t.stops.map((s) => s.hotels.status)].some(
    (x) => x === 'running' || x === 'pending',
  )
}

/** Each stop's hotel search is its own task; follow it for Olostep telemetry. */
function followStays(t: Trip) {
  for (const stop of t.stops) {
    const id = stop.hotels.task_id
    if (!id || stayStreams.has(id) || stayStreams.size >= 10) continue
    stayStreams.set(
      id,
      new EventStream(id, {
        maxAttempts: 3,
        onEvent: (e) => pushFeed(e, 'stay', id, stop.city),
      }).start(),
    )
  }
}

async function pullTrip(id: string) {
  if (tripTimer) clearTimeout(tripTimer)
  tripTimer = null
  let delay = 2500
  try {
    const raw = await api.trip(id)
    if (get().tripId !== id) return
    const trip: Trip = {
      ...raw,
      stops: (raw.stops ?? []).map((st) => ({
        ...st,
        attractions: st.attractions ?? [],
        hotels: { ...st.hotels, top: st.hotels?.top ?? [], status: st.hotels?.status ?? 'pending' },
      })),
      legs: (raw.legs ?? []).map((l) => ({ ...l, options: l.options ?? [] })),
      agents: raw.agents ?? [],
      notices: raw.notices ?? [],
    }
    set({ trip, tripError: '' })
    followStays(trip)
    if (tripSettled(trip)) return
  } catch (e) {
    if (get().tripId !== id) return
    if (e instanceof ApiError && e.status === 404) {
      tripStream?.stop()
      tripStream = null
      try {
        sessionStorage.removeItem(TRIP_KEY)
      } catch {
        /* ignore */
      }
      set({ tripError: 'Taskey no longer has this trip — the local service was probably restarted. Plan it again.' })
      return
    }
    set({ tripError: problem(e, 'Taskey lost contact with the trip planner. Retrying…') })
    delay = 5000
  }
  tripTimer = setTimeout(() => void pullTrip(id), delay)
}

function patchTripAgent(e: AppEvent) {
  const map: Partial<Record<string, AgentStatus>> = {
    agent_started: 'running',
    agent_completed: 'completed',
    agent_failed: 'failed',
  }
  // Only lifecycle events change status; Olostep calls and findings carry their own
  // status and must not mark a working leg or stay agent as finished.
  const status = map[e.event_type]
  set((s) => {
    const log = e.agent_id
      ? { ...s.tripLog, [e.agent_id]: [...(s.tripLog[e.agent_id] ?? []), e].slice(-60) }
      : s.tripLog
    if (!s.trip || !e.agent_id) return { tripLog: log }
    const known = s.trip.agents.some((a) => a.id === e.agent_id)
    const agents: Agent[] = known
      ? s.trip.agents.map((a) =>
          a.id === e.agent_id
            ? {
                ...a,
                status: status && ['pending', 'running', 'waiting', 'completed', 'failed'].includes(status) ? status : a.status,
                current_task: e.event_type === 'agent_completed' ? a.current_task : e.message,
                started_at: e.event_type === 'agent_started' ? e.timestamp : a.started_at,
                completed_at: e.event_type === 'agent_completed' ? e.timestamp : a.completed_at,
                error: e.event_type === 'agent_failed' ? e.message : a.error,
              }
            : a,
        )
      : s.trip.agents
    return { tripLog: log, trip: { ...s.trip, agents } }
  })
}

export function openTrip(id: string, prefs?: TripPrefs | null) {
  closeTrip(false)
  set({ tripId: id, trip: null, tripError: '', tripLog: {}, tripPrefs: prefs ?? get().tripPrefs })
  try {
    sessionStorage.setItem(TRIP_KEY, id)
    if (prefs) sessionStorage.setItem(TRIP_KEY + '.prefs', JSON.stringify(prefs))
  } catch {
    /* private mode */
  }
  tripStream = new EventStream(id, {
    maxAttempts: 6,
    onEvent: (e) => {
      pushFeed(e, 'trip', id)
      patchTripAgent(e)
      if (tripDebounce) clearTimeout(tripDebounce)
      tripDebounce = setTimeout(() => void pullTrip(id), 350)
    },
  }).start()
  void pullTrip(id)
}

export function closeTrip(forget = true) {
  if (tripTimer) clearTimeout(tripTimer)
  tripTimer = null
  // A refresh queued for the old trip would cancel the next trip's polling timer.
  if (tripDebounce) clearTimeout(tripDebounce)
  tripDebounce = null
  tripStream?.stop()
  tripStream = null
  for (const s of stayStreams.values()) s.stop()
  stayStreams.clear()
  if (forget) {
    set({ tripId: null, trip: null, tripError: '', tripLog: {} })
    try {
      sessionStorage.removeItem(TRIP_KEY)
      sessionStorage.removeItem(TRIP_KEY + '.prefs')
    } catch {
      /* ignore */
    }
  }
}

/** A reload must not lose a trip in progress. */
export function storedTrip(): { id: string; prefs: TripPrefs | null } | null {
  try {
    const id = sessionStorage.getItem(TRIP_KEY)
    if (!id) return null
    const raw = sessionStorage.getItem(TRIP_KEY + '.prefs')
    return { id, prefs: raw ? (JSON.parse(raw) as TripPrefs) : null }
  } catch {
    return null
  }
}

export async function chooseInTrip(choice: { leg: number; option_id: string } | { stop: number; hotel_id: string }) {
  const id = get().tripId
  if (!id) return
  try {
    const trip = await api.chooseTrip(id, choice)
    if (get().tripId === id) set({ trip, tripError: '' })
  } catch (e) {
    set({ tripError: problem(e, 'Your choice was not saved. Check the connection and try again.') })
  }
}

/* ------------------------------------------------------------------ goal */

const GOAL_KEY = 'taskey.goal_id'
const GOAL_DONE = new Set(['done', 'stopped', 'failed'])
let goalTimer: ReturnType<typeof setTimeout> | null = null
let goalStream: EventStream | null = null
let goalDebounce: ReturnType<typeof setTimeout> | null = null

export const goalFinished = (g: Goal | null) => !!g && GOAL_DONE.has(g.state)

function acceptGoal(raw: Goal) {
  const goal: Goal = { ...raw, steps: raw.steps ?? [] }
  set((s) => {
    const c = goal.state === 'needs_confirmation' ? goal.confirmation : null
    const key = c ? `${goal.goal_id}:${c.id}` : ''
    return {
      goal,
      goalError: '',
      confirmSeen: key && !s.confirmSeen[key] ? { ...s.confirmSeen, [key]: Date.now() } : s.confirmSeen,
    }
  })
  return goal
}

async function pullGoal(id: string) {
  if (goalTimer) clearTimeout(goalTimer)
  goalTimer = null
  let delay = 1000
  try {
    const raw = await api.goal(id)
    if (get().goalId !== id) return
    const goal = acceptGoal(raw)
    if (goal.scheduled?.some((entry) => entry.state === 'scheduled')) {
      delay = 10000
    } else if (GOAL_DONE.has(goal.state)) {
      goalStream?.stop()
      goalStream = null
      return
    }
  } catch (e) {
    if (get().goalId !== id) return
    if (e instanceof ApiError && e.status === 404) {
      // The service no longer knows this run (usually a restart). Stop asking.
      goalStream?.stop()
      goalStream = null
      try {
        sessionStorage.removeItem(GOAL_KEY)
      } catch {
        /* ignore */
      }
      set({ goalError: 'Taskey no longer has this run — the local service was probably restarted. Start the goal again.' })
      return
    }
    set({ goalError: problem(e, 'Taskey lost contact with the run. Retrying…') })
    delay = 3000
  }
  goalTimer = setTimeout(() => void pullGoal(id), delay)
}

export function openGoal(id: string) {
  closeGoal(false)
  set({ goalId: id, goal: null, goalError: '' })
  try {
    sessionStorage.setItem(GOAL_KEY, id)
  } catch {
    /* private mode */
  }
  goalStream = new EventStream(id, {
    maxAttempts: 6,
    onEvent: (e) => {
      pushFeed(e, 'goal', id)
      if (goalDebounce) clearTimeout(goalDebounce)
      goalDebounce = setTimeout(() => void pullGoal(id), 200)
    },
  }).start()
  void pullGoal(id)
}

export function closeGoal(forget = true) {
  if (goalTimer) clearTimeout(goalTimer)
  goalTimer = null
  // A refresh queued for the old goal would cancel the next goal's polling timer.
  if (goalDebounce) clearTimeout(goalDebounce)
  goalDebounce = null
  goalStream?.stop()
  goalStream = null
  if (forget) {
    set({ goalId: null, goal: null, goalError: '' })
    try {
      sessionStorage.removeItem(GOAL_KEY)
    } catch {
      /* ignore */
    }
  }
}

export function storedGoal() {
  try {
    return sessionStorage.getItem(GOAL_KEY)
  } catch {
    return null
  }
}

/** Answer freefall's safety gate. Only ever called from a user's click. */
export async function answerGoal(approve: boolean, confirmationId: number | string) {
  const id = get().goalId
  if (!id) return
  try {
    const goal = await api.confirmGoal(id, approve, confirmationId)
    if (get().goalId === id) acceptGoal(goal)
  } catch (e) {
    set({ goalError: problem(e, 'Your answer did not reach Taskey. With no answer the action is refused.') })
  }
  void pullGoal(id)
}

export async function continueGoal(text: string, completed: boolean) {
  const id = get().goalId
  if (!id) return
  const goal = await api.continueGoal(id, text, completed)
  if (get().goalId === id) {
    acceptGoal(goal)
    void pullGoal(id)
  }
}

export async function stopGoal() {
  const id = get().goalId
  if (!id) return
  try {
    acceptGoal(await api.stopGoal(id))
  } catch (e) {
    set({ goalError: problem(e, 'Stop was not confirmed. Press Esc twice anywhere to stop the desktop agent.') })
  }
  void pullGoal(id)
}
