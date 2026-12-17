// Package schema defines the ent data model of the call service.
// Table names / column names / constraints / partial indexes are the source of truth for the database schema (created by auto-migration at start-up).
package schema

import (
	"entgo.io/ent"
	"entgo.io/ent/dialect"
	"entgo.io/ent/dialect/entsql"
	"entgo.io/ent/schema"
	"entgo.io/ent/schema/field"
	"entgo.io/ent/schema/index"
)

const activeStates = "('CREATING','CALLER_JOINING','RINGING','ANSWERED','CONNECTED','ACTIVE','EMPTY_GRACE')"

func char64() map[string]string  { return map[string]string{dialect.Postgres: "char(64)"} }
func varch64() map[string]string { return map[string]string{dialect.Postgres: "varchar(64)"} }

// vendorText is used for **identifiers produced by the media provider** (event_id / session_id and so on).
// Always text, with no width limit: the format and length of such values are defined by the provider and may change without notice,
// so a bounded column such as varchar(64) can overflow and make webhook processing fail and be redelivered endlessly.
// Widening it to varchar(128) would only move the threshold;
// text costs nothing extra in Postgres, even as a primary key, so it removes this whole class of bugs.
func vendorText() map[string]string { return map[string]string{dialect.Postgres: "text"} }

// Call maps to the table calls: the main state machine; a terminal row is the archived record.
type Call struct{ ent.Schema }

func (Call) Annotations() []schema.Annotation {
	return []schema.Annotation{
		entsql.Annotation{Table: "calls"},
		entsql.Check(`(call_type = 'GROUP') = (group_id IS NOT NULL)`),
		entsql.Check(`(call_type = 'ONE_TO_ONE') = (callee_pubkey IS NOT NULL)`),
	}
}

func (Call) Fields() []ent.Field {
	return []ent.Field{
		// call_id: a server-generated UUIDv4, also used as the provider room name and the CallKit uuid, never reused.
		field.String("id").StorageKey("call_id").SchemaType(varch64()).Immutable(),
		field.String("call_type").SchemaType(map[string]string{dialect.Postgres: "varchar(16)"}).Immutable(),
		field.String("conversation_id").SchemaType(varch64()).Immutable(),
		field.String("group_id").SchemaType(char64()).Optional().Nillable().Immutable(),
		field.String("state").SchemaType(map[string]string{dialect.Postgres: "varchar(16)"}),
		field.Int64("state_version").Default(1),
		field.String("caller_pubkey").SchemaType(char64()).Immutable(),
		field.String("callee_pubkey").SchemaType(char64()).Optional().Nillable().Immutable(),
		field.String("caller_device_id").SchemaType(varch64()).Optional().Nillable(),
		field.String("accepted_device_id").SchemaType(varch64()).Optional().Nillable(),
		// caller_name / group_name: display names reported by the caller at creation, used only in push payloads.
		// text has no width limit: names come from client metadata. group_name can be filled in by a later /invite.
		field.Text("caller_name").Default(""),
		field.Text("group_name").Default(""),
		// pending_toasts: members blocked by the busy rule who have not yet received the "did not join this group call" notice -> inviter.
		// The notice must come after the group call record "created": re-invitations made before the call was created / "created" was published are parked here
		// and taken in the same transaction in which the worker publishing "created" completes its task, then pushed.
		field.JSON("pending_toasts", map[string]string{}).Optional(),
		field.Bool("is_video").Default(false),
		field.Text("room_url").Optional().Nillable(),
		field.Int64("room_exp_at"),
		field.Int64("creating_deadline_at").Optional().Nillable(),
		// creation_lease_until replaces the former call_idempotency_records.continuation_lease_until.
		// A valid lease means the first POST /calls is still creating the room at the provider; a resend from the same caller + callee + device
		// returns CALL_CREATING; after the lease is explicitly released or expires (process crash), a conditional update ensures that only one
		// resend takes over and continues, so no call stays stuck in CREATING with nobody advancing it.
		field.Int64("creation_lease_until").Optional().Nillable(),
		field.Int64("first_join_deadline_at").Optional().Nillable(),
		field.Int64("ring_deadline_at").Optional().Nillable(),
		field.Int64("join_deadline_at").Optional().Nillable(),
		field.Int64("leave_confirm_deadline_at").Optional().Nillable(),
		field.Int64("grace_deadline_at").Optional().Nillable(),
		field.Int64("connected_at").Optional().Nillable(),
		field.Int64("ended_at").Optional().Nillable(),
		field.String("end_reason").SchemaType(map[string]string{dialect.Postgres: "varchar(32)"}).Optional().Nillable(),
		field.Int64("state_changed_at"),
		field.Time("created_at").Default(nowFn).Immutable(),
		field.Time("updated_at").Default(nowFn).UpdateDefault(nowFn),
	}
}

func (Call) Indexes() []ent.Index {
	return []ent.Index{
		// Unique active call per group (final arbitration in the storage layer).
		index.Fields("group_id").Unique().
			StorageKey("uk_calls_active_group").
			Annotations(entsql.IndexWhere("state IN " + activeStates)),
		// Set of active calls (30s reconciliation / room_exp scan).
		index.Fields("state").StorageKey("idx_calls_active").
			Annotations(entsql.IndexWhere("state IN " + activeStates)),
		index.Fields("room_exp_at").StorageKey("idx_calls_room_exp_active").
			Annotations(entsql.IndexWhere("state IN " + activeStates)),
		// Deadline scan: must be set to NULL when leaving the corresponding state, so the partial index stays small.
		index.Fields("creating_deadline_at").StorageKey("idx_calls_creating_deadline").
			Annotations(entsql.IndexWhere("creating_deadline_at IS NOT NULL")),
		index.Fields("first_join_deadline_at").StorageKey("idx_calls_first_join_deadline").
			Annotations(entsql.IndexWhere("first_join_deadline_at IS NOT NULL")),
		index.Fields("ring_deadline_at").StorageKey("idx_calls_ring_deadline").
			Annotations(entsql.IndexWhere("ring_deadline_at IS NOT NULL")),
		index.Fields("join_deadline_at").StorageKey("idx_calls_join_deadline").
			Annotations(entsql.IndexWhere("join_deadline_at IS NOT NULL")),
		index.Fields("leave_confirm_deadline_at").StorageKey("idx_calls_leave_confirm_deadline").
			Annotations(entsql.IndexWhere("leave_confirm_deadline_at IS NOT NULL")),
		index.Fields("grace_deadline_at").StorageKey("idx_calls_grace_deadline").
			Annotations(entsql.IndexWhere("grace_deadline_at IS NOT NULL")),
	}
}
