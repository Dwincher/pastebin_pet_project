PASTE_EVENTS = "paste-events"
PASTE_VIEWS = "paste-views"
PASTE_EVENTS_DLQ = "paste-events-dlq"

RETENTION_MS = {
    PASTE_EVENTS: 7 * 86_400_000,
    PASTE_VIEWS: 3 * 86_400_000,
    PASTE_EVENTS_DLQ: 14 * 86_400_000,
}
