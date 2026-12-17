package schema

import (
	"time"

	"entgo.io/ent"
	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/entsql"
	"entgo.io/ent/schema"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/index"
)

// nowFn is the single time source for bookkeeping (business timestamps are always BIGINT milliseconds, written by the application layer).
func nowFn() time.Time { return time.Now() }

// CallStateTransition maps to the table call_state_transitions: an audit of the business loop written in the same transaction as the state update.
type CallStateTransition struct{ ent.Schema }

func (CallStateTransition) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "call_state_transitions"}}
}

func (CallStateTransition) Fields() []ent.Field {
	return []ent.Field{
		field.String("call_id").SchemaType(varch64()).Immutable(),
		field.Int64("state_version_after").Immutable(),
		field.String("from_state").SchemaType(map[string]string{dialect.Postgres: "varchar(16)"}).Optional().Nillable().Immutable(),
		field.String("to_state").SchemaType(map[string]string{dialect.Postgres: "varchar(16)"}).Immutable(),
		field.String("reason").SchemaType(map[string]string{dialect.Postgres: "varchar(32)"}).Optional().Nillable().Immutable(),
		field.String("transition_source").SchemaType(map[string]string{dialect.Postgres: "varchar(16)"}).Immutable(),
		field.String("actor_user_pubkey").SchemaType(char64()).Optional().Nillable().Immutable(),
		field.String("actor_device_id").SchemaType(varch64()).Optional().Nillable().Immutable(),
		// source_id stores the original provider event_id on webhook transitions -> vendorText.
		field.String("source_id").SchemaType(vendorText()).Optional().Nillable().Immutable(),
		field.Int64("occurred_at").Immutable(),
	}
}

func (CallStateTransition) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("call_id", "state_version_after").Unique().StorageKey("uk_transitions_call_version"),
	}
}

// CallActiveSlot maps to the table call_active_slots: at most one 1v1 call per user at a time (the last line of defence for busy and glare).
type CallActiveSlot struct{ ent.Schema }

func (CallActiveSlot) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "call_active_slots"}}
}

func (CallActiveSlot) Fields() []ent.Field {
	return []ent.Field{
		field.String("id").StorageKey("user_pubkey").SchemaType(char64()).Immutable(),
		field.String("call_id").SchemaType(varch64()).Immutable(),
		field.Time("created_at").Default(nowFn).Immutable(),
	}
}

func (CallActiveSlot) Indexes() []ent.Index {
	return []ent.Index{index.Fields("call_id").StorageKey("idx_slots_call")}
}

// CallSession maps to the table call_sessions: media session facts (tombstone / SUPERSEDED replacement semantics).
type CallSession struct{ ent.Schema }

func (CallSession) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "call_sessions"}}
}

func (CallSession) Fields() []ent.Field {
	return []ent.Field{
		field.String("call_id").SchemaType(varch64()).Immutable(),
		field.String("user_pubkey").SchemaType(char64()).Immutable(),
		field.String("session_id").SchemaType(vendorText()).Immutable(), // verbatim from the provider
		field.String("session_state").SchemaType(map[string]string{dialect.Postgres: "varchar(16)"}),
		field.Int64("joined_at").Optional().Nillable(),
		field.Int64("left_at").Optional().Nillable(),
		field.Time("created_at").Default(nowFn).Immutable(),
		field.Time("updated_at").Default(nowFn).UpdateDefault(nowFn),
	}
}

func (CallSession) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("call_id", "session_id").Unique().StorageKey("uk_sessions_call_session"),
		// At most one JOINED row per (call_id, user_pubkey).
		index.Fields("call_id", "user_pubkey").Unique().StorageKey("uk_sessions_joined").
			Annotations(entsql.IndexWhere("session_state = 'JOINED'")),
		index.Fields("call_id", "user_pubkey").StorageKey("idx_sessions_call_user"),
	}
}

// CallInvite maps to the table call_invites: group invitations (per-member ringing, no invitation state machine).
type CallInvite struct{ ent.Schema }

func (CallInvite) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "call_invites"}}
}

func (CallInvite) Fields() []ent.Field {
	return []ent.Field{
		field.String("call_id").SchemaType(varch64()).Immutable(),
		field.String("invitee_pubkey").SchemaType(char64()).Immutable(),
		field.String("inviter_pubkey").SchemaType(char64()),
		// inviter_name: display name reported by the inviter with /invite, used by the incoming-call push to this invitee.
		field.Text("inviter_name").Default(""),
		field.Int64("invite_deadline_at"),
		// Accept time (ms). NULL = ringing; non-NULL = accepted but not yet in the room. The row is kept so that
		// this window still counts as busy and as a valid invitation; the deadline is also reset to
		// 20s to join the room after accepting. Someone who joins from the banner has no invitation row, so one is added on /accept too.
		field.Int64("accepted_at").Optional(),
		field.Time("created_at").Default(nowFn),
	}
}

func (CallInvite) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("call_id", "invitee_pubkey").Unique().StorageKey("uk_invites_call_invitee"),
		index.Fields("invitee_pubkey").StorageKey("idx_invites_invitee"),
		// The scan for expired invitations runs every 5s; without this it would be a full table scan every 5s.
		index.Fields("invite_deadline_at").StorageKey("idx_invites_deadline"),
	}
}

// WebhookEvent maps to the table call_webhook_events: provider event deduplication (exactly-once effect).
type WebhookEvent struct{ ent.Schema }

func (WebhookEvent) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "call_webhook_events"}}
}

func (WebhookEvent) Fields() []ent.Field {
	return []ent.Field{
		// The event id is a provider-defined identifier of the form {domainId}-{eventType}-{uuid}-{unixMillis} (67 characters),
		// so a bounded column such as varchar(64) would make every insert fail (22001), and the webhook
		// would be answered with 503 and redelivered endlessly.
		// Widening the column is still guessing a width, so the vendorText rule applies (see call.go).
		field.String("id").StorageKey("event_id").SchemaType(vendorText()).Immutable(),
		field.Time("processed_at").Default(nowFn).Immutable(),
	}
}

func (WebhookEvent) Indexes() []ent.Index {
	return []ent.Index{index.Fields("processed_at").StorageKey("idx_webhook_processed")}
}

// RoomDeleteTask maps to the table call_room_delete_tasks: the final means of revoking tokens.
type RoomDeleteTask struct{ ent.Schema }

func (RoomDeleteTask) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "call_room_delete_tasks"}}
}

func (RoomDeleteTask) Fields() []ent.Field {
	return []ent.Field{
		field.String("id").StorageKey("room_name").SchemaType(varch64()).Immutable(),
		field.String("call_id").SchemaType(varch64()).Immutable(),
		field.String("status").SchemaType(map[string]string{dialect.Postgres: "varchar(16)"}).Default("PENDING"),
		field.Int64("next_retry_at"),
		field.Int("attempt_count").Default(0),
		field.Text("last_error").Optional().Nillable(),
		field.Time("created_at").Default(nowFn).Immutable(),
		field.Time("done_at").Optional().Nillable(),
	}
}

func (RoomDeleteTask) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("next_retry_at").StorageKey("idx_room_delete_pending").
			Annotations(entsql.IndexWhere("status = 'PENDING'")),
	}
}

// NostrPublishTask maps to the table call_nostr_publish_tasks: call-record publishing (written only within the publish window).
//
// A call can have two tasks: for a group, created (first activation) and ended (terminal state). The primary key column is still called
// call_id (a column name cannot be changed by ent auto-migration), but its value is the task key `<call_id>:<kind>`; the real call id
// is in call_ref. Legacy rows have id = call_id with empty call_ref / kind and are always read as ended.
type NostrPublishTask struct{ ent.Schema }

func (NostrPublishTask) Annotations() []schema.Annotation {
	return []schema.Annotation{entsql.Annotation{Table: "call_nostr_publish_tasks"}}
}

func (NostrPublishTask) Fields() []ent.Field {
	return []ent.Field{
		field.String("id").StorageKey("call_id").SchemaType(varch64()).Immutable(), // task key <call_id>:<kind>
		field.String("call_ref").SchemaType(varch64()).Optional().Nillable().Immutable(),
		field.String("kind").SchemaType(map[string]string{dialect.Postgres: "varchar(16)"}).Optional().Nillable().Immutable(),
		field.String("status").SchemaType(map[string]string{dialect.Postgres: "varchar(16)"}).Default("PENDING"),
		field.Int64("next_retry_at"),
		field.Int("attempt_count").Default(0),
		field.Text("last_error").Optional().Nillable(),
		field.Time("created_at").Default(nowFn).Immutable(),
		field.Time("done_at").Optional().Nillable(),
	}
}

func (NostrPublishTask) Indexes() []ent.Index {
	return []ent.Index{
		index.Fields("next_retry_at").StorageKey("idx_nostr_publish_pending").
			Annotations(entsql.IndexWhere("status = 'PENDING'")),
	}
}
