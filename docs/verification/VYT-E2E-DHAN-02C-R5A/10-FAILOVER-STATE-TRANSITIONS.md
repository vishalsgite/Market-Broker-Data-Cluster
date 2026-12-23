# Transitions

HISTORICAL and STANDBY are passive. INITIALIZING attempts a single serialized registration. An occupied, invalid or unacknowledged attempt stays BLOCKED and startup fails. ACTIVE periodically observes its own registration. Missing confirmation closes local admission at budget expiry. Failed observation produces UNCERTAIN. Only the same still-current registration can resume. FENCED and STOPPED do not retry as a successor. A stopped process cannot certify remote drain. The in-progress local spool retains its independent shutdown rules.

Operator replacement is a separate, externally proven transition. No candidate competes for someone else's identity or vacated storage by timeout. Outstanding custody is unresolved even after successful takeover. The recorded latency for the synthetic handover includes the controlled interruption and successor claim, excludes physical host fencing and cannot be used as an operational SLA.
