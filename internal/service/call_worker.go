package service

import (
	"errors"
	"sort"
	"time"

	"github.com/MosaviOrg/Mosavi-Call-Service/internal/model/call"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/apicontext"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/log"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/pkg/mediaprovider"
	"github.com/MosaviOrg/Mosavi-Call-Service/internal/repo"
)

// RunWorkers: the worker for room deletion and Nostr publishing tasks (the task table pattern).
// The terminal transaction only writes the task, and here it is claimed with a lease and retried with exponential backoff; deleting the room revokes all credentials of that room.
func (s *Service) RunWorkers(ctx *apicontext.ApiContext) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Each round derives a child trace, on the same basis as the scanner (see RunScanner).
			round := ctx.Trace()
			s.runRoomDeletes(round)
			s.runNostrPublishes(round)
		}
	}
}

// taskEscalateAttempts: a task that has failed this many times is logged at ERROR (before that WARN): the dependency
// is still down after the retries. Each task is retried with backoff (up to backoffCap), which bounds the lines.
const taskEscalateAttempts = 5

// claimRoomDeletesStreak / claimNostrStreak track consecutive claim failures (one claim every 2 s): WARN at first,
// ERROR from the fifth consecutive failure (at most one per minute), INFO on recovery.
var (
	claimRoomDeletesStreak = log.NewFailStreak(5)
	claimNostrStreak       = log.NewFailStreak(5)
)

// logTaskFailure writes the line of a failed task attempt: WARN, ERROR once the task has failed taskEscalateAttempts times.
func logTaskFailure(logger *log.ContextLogger, attempts int, template string, args ...interface{}) {
	if attempts >= taskEscalateAttempts {
		logger.Errorf(template, args...)
		return
	}
	logger.Warnf(template, args...)
}

const (
	taskLease   = 30 * time.Second
	taskBatch   = 20
	backoffBase = 2 * time.Second
	backoffCap  = 5 * time.Minute
)

func (s *Service) runRoomDeletes(ctx *apicontext.ApiContext) {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId())
	tasks, err := s.RoomDeleteRepo.Claim(ctx, s.now(), taskLease, taskBatch)
	if err != nil {
		claimRoomDeletesStreak.Failf(logger, "[Worker] claim room delete tasks failed: %s", log.SafeErr(err))
		return
	}
	claimRoomDeletesStreak.OK(logger, "[Worker] claim room delete tasks")
	for _, t := range tasks {
		if err := s.provider.DeleteRoom(ctx, mediaprovider.RoomRef{Name: t.Key}); err != nil {
			next := s.now().Add(repo.Backoff(backoffBase, backoffCap, t.Attempts))
			logTaskFailure(logger.WithFields(log.String("callId", t.Key)), t.Attempts,
				"[Worker] room delete failed attempts=%d: %s", t.Attempts, log.SafeErr(err))
			if err := s.RoomDeleteRepo.Fail(ctx, t.Key, next, err.Error()); err != nil {
				logger.WithFields(log.String("callId", t.Key)).
					Warnf("[Worker] mark room delete failed error: %s", log.SafeErr(err))
			}
			continue
		}
		if err := s.RoomDeleteRepo.Complete(ctx, t.Key); err != nil {
			logger.WithFields(log.String("callId", t.Key)).
				Warnf("[Worker] complete room delete failed: %s", log.SafeErr(err))
		}
	}
}

func (s *Service) runNostrPublishes(ctx *apicontext.ApiContext) {
	logger := log.WithTraceIds(ctx.GetTraceId(), ctx.GetRootTraceId())
	tasks, err := s.NostrTaskRepo.Claim(ctx, s.now(), taskLease, taskBatch)
	if err != nil {
		claimNostrStreak.Failf(logger, "[Worker] claim nostr tasks failed: %s", log.SafeErr(err))
		return
	}
	claimNostrStreak.OK(logger, "[Worker] claim nostr tasks")
	for _, t := range tasks {
		c, err := s.CallRepo.Get(ctx, nil, t.CallID)
		if err != nil {
			tl := logger.WithFields(log.String("callId", t.CallID))
			// The task is completed in both cases (known behaviour, unchanged): with any read error other than
			// not-found the call record of this task is not published.
			if errors.Is(err, repo.ErrNotFound) {
				tl.Infof("[Worker] call of the nostr task no longer exists, completing the task kind=%s", t.Kind)
			} else {
				tl.Errorf("[Worker] reading the call of the nostr task failed, completing the task without publishing kind=%s: %s", t.Kind, log.SafeErr(err))
			}
			if err := s.NostrTaskRepo.Complete(ctx, nil, t.Key); err != nil {
				tl.Warnf("[Worker] complete nostr task failed: %s", log.SafeErr(err))
			}
			continue
		}
		if err := s.nostr.PublishCallRecord(ctx, c, call.RecordKind(t.Kind), s.talkDurationMS(ctx, c), s.callParticipants(ctx, c)); err != nil {
			next := s.now().Add(repo.Backoff(backoffBase, backoffCap, t.Attempts))
			// The relay details are in the error (nostr_server logs them at DEBUG only): this is the one line.
			logTaskFailure(logger.WithFields(log.String("callId", t.CallID)), t.Attempts,
				"[Worker] nostr publish failed attempts=%d: %s", t.Attempts, log.SafeErr(err))
			if err := s.NostrTaskRepo.Fail(ctx, t.Key, next, err.Error()); err != nil {
				logger.WithFields(log.String("callId", t.CallID)).
					Warnf("[Worker] mark nostr publish failed error: %s", log.SafeErr(err))
			}
			continue
		}
		if call.RecordKind(t.Kind) == call.RecordCreated {
			err = s.completeCreated(ctx, c, t.Key)
		} else {
			err = s.NostrTaskRepo.Complete(ctx, nil, t.Key)
		}
		if err != nil {
			logger.WithFields(log.String("callId", t.CallID)).
				Warnf("[Worker] complete nostr publish failed: %s", log.SafeErr(err))
		}
	}
}

// completeCreated: after the group call record "created" has been sent, the parked "did not join this group call" notices are taken in the same transaction as the task completion,
// and pushed after the commit, so the notice always comes after created. The re-invitation path holds the same call row lock to decide
// whether created has completed: before completion it parks and after completion it sends directly, so neither side misses a send.
func (s *Service) completeCreated(ctx *apicontext.ApiContext, c *call.Call, key string) error {
	tx, err := s.CallRepo.BeginTransaction(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	toasts, err := s.CallRepo.TakePendingToasts(ctx, tx, c.CallID)
	if err != nil {
		return err
	}
	if err := s.NostrTaskRepo.Complete(ctx, tx, key); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	byInviter := map[string][]string{}
	for member, inviter := range toasts {
		byInviter[inviter] = append(byInviter[inviter], member)
	}
	for inviter, members := range byInviter {
		sort.Strings(members)
		s.toastGroupBusy(ctx, c, inviter, members, s.now())
	}
	return nil
}
