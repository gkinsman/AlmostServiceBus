export interface EmulatorInfo {
  connectionString: string
  amqpPort: number
  managementPort: number
  dashboardPort: number
}

export interface NamespaceInfo {
  name: string
  queueCount: number
  topicCount: number
  lastActivityAt: string
}

export interface EntityOverview {
  queues: QueueInfo[]
  topics: TopicInfo[]
}

export interface QueueInfo {
  name: string
  messageCount: number
  deadLetterCount: number
  totalMessageCount: number
  consumedCount: number
  /** Dropped because their time-to-live passed. */
  expiredCount: number
  maxDeliveryCount: number
  forwardTo: string | null
}

export interface TopicInfo {
  name: string
  subscriptions: SubscriptionInfo[]
}

export interface SubscriptionInfo {
  name: string
  forwardTo: string | null
  messageCount: number
  deadLetterCount: number
  ruleCount: number
}

export type EntityType = 'queue' | 'topic' | 'subscription'

export interface MessageInfo {
  messageId: string
  sequenceNumber: number
  contentType: string | null
  correlationId: string | null
  deliveryCount: number
  enqueuedTimeUtc: string
  subject: string | null
  applicationProperties: Record<string, unknown> | null
  bodyText: string | null
  scalarProperties: Record<string, unknown> | null
  state: 'Active' | 'Consumed' | 'DeadLettered' | 'Deferred' | 'Expired'
  deadLetterReason?: string | null
  deadLetterErrorDescription?: string | null
  deadLetterSource?: string | null
}

/** GET /namespaces/{ns}/queues/{name}/properties. Durations are ISO 8601; null means unbounded. */
export interface QueueProperties {
  name: string
  lockDuration: string
  maxDeliveryCount: number
  requiresSession: boolean
  defaultMessageTimeToLive: string | null
  deadLetteringOnMessageExpiration: boolean
  requiresDuplicateDetection: boolean
  duplicateDetectionHistoryTimeWindow: string | null
  enableBatchedOperations: boolean
  enablePartitioning: boolean
  enableExpress: boolean
  maxSizeInMegabytes: number
  autoDeleteOnIdle: string | null
  forwardTo: string | null
  forwardDeadLetteredMessagesTo: string | null
  userMetadata: string | null
  messageCount: number
  deadLetterCount: number
  totalMessageCount: number
  consumedCount: number
  sessionCount: number
}

export interface MessageEvent {
  type: 'Enqueued' | 'Completed' | 'DeadLettered' | 'Abandoned' | 'Deferred' | 'NamespaceCreated' | 'Expired'
  namespace: string
  entity: string
  messageId: string
  sequenceNumber: number
  contentType: string | null
  bodyPreview: string | null
  scalarProperties: Record<string, unknown> | null
  timestamp: string
  /** Only on Enqueued events. */
  applicationProperties?: Record<string, unknown> | null
  subject?: string | null
  correlationId?: string | null
}

export interface EntityGroup {
  prefix: string
  topics: TopicInfo[]
  collapsed: boolean
}

/** One namespace's broker metrics (or their sum, named "*"), from GET /api/dashboard/metrics. */
/** Messages per second over the emulator's last sampling interval. */
export interface MessageRates {
  sent: number
  delivered: number
  completed: number
  abandoned: number
  deadLettered: number
}

export interface NamespaceMetrics {
  name: string
  /** Running totals since the emulator started. */
  sent: number
  delivered: number
  completed: number
  abandoned: number
  deadLettered: number
  /** Current values. */
  activeLinks: number
  activeMessages: number
  scheduledMessages: number
  deadLetterMessages: number
  rates: MessageRates
}

/** One sample, overall or of one namespace, taken by the emulator every `intervalMs`. */
export interface MetricsPoint {
  timestamp: string
  rates: MessageRates
  /** Overall only: connections belong to no namespace, so a namespace's points have null. */
  activeConnections: number | null
  activeLinks: number
  activeMessages: number
  scheduledMessages: number
  deadLetterMessages: number
}

export interface BrokerMetrics {
  timestamp: string
  /** Open AMQP connections across all namespaces (a connection's namespace isn't known when it opens). */
  activeConnections: number
  totals: NamespaceMetrics
  namespaces: NamespaceMetrics[]
  /** Oldest first: the whole window, or only the samples after `since`; overall, or `historyNamespace`'s. */
  history: MetricsPoint[]
  historyNamespace: string | null
  intervalMs: number
  windowMs: number
}
