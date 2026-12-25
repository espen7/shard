package shard

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/espen7/shard/internal/hub"
)

type entityManagerAny interface {
	receiveUnary(ctx context.Context, msg BinaryMessage) BinaryReply
	receiveStream(ctx context.Context, msg BinaryMessage, input *Stream[BinaryMessage]) *Stream[BinaryReply]
	entityIDs() []string
	terminateEntity(entityID string)
	terminateEntitiesOnShards(shards map[ShardID]struct{})
	terminateAllEntities()
	close()
}

type singletonEntry struct {
	name   string
	run    func(context.Context)
	cancel context.CancelFunc
	doneCh chan struct{}
}

// Sharding is the pod-side runtime managing local entities, singletons,
// cached shard routing, and pod-to-pod communication.
type Sharding struct {
	address       PodAddress
	cfg           Config
	storage       Storage
	pods          Pods
	managerClient ShardManagerClient
	regEvents     *hub.Hub[RegistrationEvent]

	assignMu           sync.Mutex
	shardAssignments   map[ShardID]PodAddress
	assignmentsVersion uint64

	entitiesMu   sync.RWMutex
	entityStates map[string]entityManagerAny

	singletonsMu sync.Mutex
	singletons   []*singletonEntry

	staleMu          sync.Mutex
	lastStaleRefresh time.Time

	unhealthyMu       sync.Mutex
	lastUnhealthySent time.Time

	isShuttingDown atomic.Bool

	runCtx    context.Context
	runCancel context.CancelFunc
	wgMu      sync.RWMutex
	closed    bool
	wg        sync.WaitGroup
	closeOnce sync.Once
}

// New starts a Sharding runtime, performs the initial shard assignment sync, and returns the instance.
func New(
	ctx context.Context,
	cfg Config,
	storage Storage,
	pods Pods,
	managerClient ShardManagerClient,
) (*Sharding, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if storage == nil {
		return nil, errors.New("sharding new: storage must not be nil")
	}
	if pods == nil {
		return nil, errors.New("sharding new: pods must not be nil")
	}
	if managerClient == nil {
		return nil, errors.New("sharding new: shard manager client must not be nil")
	}

	runCtx, runCancel := context.WithCancel(context.Background())
	s := &Sharding{
		address:          cfg.SelfAddress(),
		cfg:              cfg,
		storage:          storage,
		pods:             pods,
		managerClient:    managerClient,
		regEvents:        hub.New[RegistrationEvent](64),
		shardAssignments: make(map[ShardID]PodAddress),
		entityStates:     make(map[string]entityManagerAny),
		lastStaleRefresh: time.Now().Add(-cfg.RefreshAssignmentsRetryInterval),
		runCtx:           runCtx,
		runCancel:        runCancel,
	}

	// Log registration events.
	evCh := s.regEvents.Subscribe(runCtx)
	s.spawn(func(c context.Context) {
		for {
			select {
			case <-c.Done():
				return
			case ev, ok := <-evCh:
				if !ok {
					return
				}
				s.cfg.Logger.Info(ev.String())
			}
		}
	})

	readyCh := make(chan struct{})
	s.startRefreshAssignments(readyCh)

	select {
	case <-readyCh:
		return s, nil
	case <-ctx.Done():
		_ = s.Close(context.Background())
		return nil, ctx.Err()
	}
}

// Close shuts down background watchers, singletons, and all registered entity managers.
func (s *Sharding) Close(ctx context.Context) error {
	s.closeOnce.Do(func() {
		s.wgMu.Lock()
		s.closed = true
		s.wgMu.Unlock()

		s.runCancel()
		s.wg.Wait()

		// Interrupt any remaining singletons.
		s.singletonsMu.Lock()
		var cancels []context.CancelFunc
		var dones []<-chan struct{}
		for _, entry := range s.singletons {
			if entry.cancel != nil {
				cancels = append(cancels, entry.cancel)
				dones = append(dones, entry.doneCh)
				entry.cancel = nil
				entry.doneCh = nil
			}
		}
		s.singletonsMu.Unlock()
		for _, c := range cancels {
			c()
		}
		for _, d := range dones {
			<-d
		}

		// Close all entity managers.
		s.entitiesMu.Lock()
		managers := make([]entityManagerAny, 0, len(s.entityStates))
		for name, mgr := range s.entityStates {
			if mgr != nil {
				managers = append(managers, mgr)
				s.entityStates[name] = nil
			}
		}
		s.entitiesMu.Unlock()

		var closeWG sync.WaitGroup
		for _, mgr := range managers {
			closeWG.Add(1)
			go func(m entityManagerAny) {
				defer closeWG.Done()
				m.close()
			}(mgr)
		}
		closeWG.Wait()

		s.regEvents.Close()
	})
	return nil
}

// Role returns this pod's configured Role.
func (s *Sharding) Role() Role { return s.cfg.Role }

// Address returns this pod's PodAddress.
func (s *Sharding) Address() PodAddress { return s.address }

// GetShardID computes the 1-based shard ID for entityID under recipient.
func (s *Sharding) GetShardID(recipient Recipient, entityID string) ShardID {
	return recipient.ShardID(entityID, s.cfg.NumberOfShards)
}

// Register notifies the Shard Manager that this pod can now receive shards and starts singletons if needed.
func (s *Sharding) Register(ctx context.Context) error {
	s.cfg.Logger.Debug("registering pod to Shard Manager", "pod", s.address)
	s.isShuttingDown.Store(false)
	if err := s.managerClient.Register(ctx, s.address, s.cfg.Role); err != nil {
		return err
	}
	s.startSingletonsIfNeeded()
	return nil
}

// Unregister drains local entities and singletons, then notifies the Shard Manager.
func (s *Sharding) Unregister(ctx context.Context) error {
	var lastErr error
	for attempt := 0; attempt <= s.cfg.UnregisterRetryCount; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		lastErr = s.unregisterOnce(ctx)
		if lastErr == nil {
			return nil
		}
		if attempt == s.cfg.UnregisterRetryCount {
			break
		}
		timer := time.NewTimer(s.cfg.UnregisterRetryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	if lastErr != nil {
		s.cfg.Logger.Warn("error while unregistering from Shard Manager", "err", lastErr)
	}
	return lastErr
}

func (s *Sharding) unregisterOnce(ctx context.Context) error {
	// Verify Shard Manager is reachable before stopping local entities.
	if _, err := s.managerClient.GetAssignments(ctx, s.cfg.Role); err != nil {
		return err
	}

	s.cfg.Logger.Debug("stopping local entities")
	s.isShuttingDown.Store(true)

	s.entitiesMu.RLock()
	managers := make([]entityManagerAny, 0, len(s.entityStates))
	for _, mgr := range s.entityStates {
		if mgr != nil {
			managers = append(managers, mgr)
		}
	}
	s.entitiesMu.RUnlock()

	var wg sync.WaitGroup
	for _, mgr := range managers {
		wg.Add(1)
		go func(m entityManagerAny) {
			defer wg.Done()
			m.terminateAllEntities()
		}(mgr)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		s.stopSingletonsWithTimeout(s.cfg.EntityTerminationTimeout)
	}()
	wg.Wait()

	s.cfg.Logger.Debug("unregistering pod from Shard Manager", "pod", s.address)
	return s.managerClient.Unregister(ctx, s.address)
}

// IsSingletonNode reports whether this pod currently hosts shard 1 and is not shutting down.
func (s *Sharding) IsSingletonNode() bool {
	if s.isShuttingDown.Load() {
		return false
	}
	s.assignMu.Lock()
	addr, ok := s.shardAssignments[1]
	s.assignMu.Unlock()
	return ok && addr == s.address
}

// RegisterSingleton registers a computation that runs only on the pod hosting shard 1.
func (s *Sharding) RegisterSingleton(name string, run func(context.Context)) {
	s.singletonsMu.Lock()
	s.singletons = append(s.singletons, &singletonEntry{name: name, run: run})
	s.singletonsMu.Unlock()

	s.startSingletonsIfNeeded()
	s.regEvents.Publish(RegistrationEvent{Kind: EventSingletonRegistered, Name: name})
}

func (s *Sharding) startSingletonsIfNeeded() {
	if !s.IsSingletonNode() {
		return
	}
	s.singletonsMu.Lock()
	defer s.singletonsMu.Unlock()
	if !s.IsSingletonNode() {
		return
	}
	for _, entry := range s.singletons {
		if entry.cancel != nil {
			continue
		}
		s.cfg.Logger.Debug("starting singleton", "name", entry.name)
		s.cfg.Metrics.AddSingletons(s.cfg.Role, entry.name, 1)

		sCtx, sCancel := context.WithCancel(context.Background())
		doneCh := make(chan struct{})
		entry.cancel = sCancel
		entry.doneCh = doneCh

		go func(fn func(context.Context), c context.Context, done chan struct{}) {
			defer close(done)
			fn(c)
		}(entry.run, sCtx, doneCh)
	}
}

func (s *Sharding) stopSingletonsIfNeeded(wait bool) {
	if s.IsSingletonNode() {
		return
	}
	s.singletonsMu.Lock()
	if s.IsSingletonNode() {
		s.singletonsMu.Unlock()
		return
	}
	var cancels []context.CancelFunc
	var dones []<-chan struct{}
	for _, entry := range s.singletons {
		if entry.cancel != nil {
			s.cfg.Logger.Debug("stopping singleton", "name", entry.name)
			s.cfg.Metrics.AddSingletons(s.cfg.Role, entry.name, -1)
			cancels = append(cancels, entry.cancel)
			dones = append(dones, entry.doneCh)
			entry.cancel = nil
			entry.doneCh = nil
		}
	}
	s.singletonsMu.Unlock()

	for _, c := range cancels {
		c()
	}
	if wait {
		for _, d := range dones {
			<-d
		}
	}
}

func (s *Sharding) stopSingletonsWithTimeout(timeout time.Duration) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.stopSingletonsIfNeeded(true)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		s.cfg.Logger.Warn("stopping singletons timed out during unregister", "timeout", timeout)
	}
}

// HandleAssign handles a shard assignment command from the Shard Manager.
func (s *Sharding) HandleAssign(_ context.Context, shards []ShardID) {
	if s.isShuttingDown.Load() {
		return
	}
	s.assignMu.Lock()
	added := 0
	for _, id := range shards {
		if cur, ok := s.shardAssignments[id]; !ok || cur != s.address {
			added++
		}
		s.shardAssignments[id] = s.address
	}
	s.assignmentsVersion++
	s.assignMu.Unlock()

	if added > 0 {
		s.cfg.Metrics.AddShards(s.cfg.Role, added)
	}
	s.startSingletonsIfNeeded()
	s.cfg.Logger.Debug("assigned shards", "shards", RenderShardIDs(shards))
}

// HandleUnassign drains entities on the unassigned shards and stops singletons if shard 1 left.
func (s *Sharding) HandleUnassign(_ context.Context, shards []ShardID) {
	shardSet := make(map[ShardID]struct{}, len(shards))
	for _, id := range shards {
		shardSet[id] = struct{}{}
	}

	s.assignMu.Lock()
	removed := 0
	for _, id := range shards {
		if cur, ok := s.shardAssignments[id]; ok && cur == s.address {
			delete(s.shardAssignments, id)
			removed++
		}
	}
	s.assignmentsVersion++
	s.assignMu.Unlock()

	s.cfg.Logger.Debug("unassigning shards", "shards", RenderShardIDs(shards))

	s.entitiesMu.RLock()
	managers := make([]entityManagerAny, 0, len(s.entityStates))
	for _, mgr := range s.entityStates {
		if mgr != nil {
			managers = append(managers, mgr)
		}
	}
	s.entitiesMu.RUnlock()

	var wg sync.WaitGroup
	for _, mgr := range managers {
		wg.Add(1)
		go func(m entityManagerAny) {
			defer wg.Done()
			m.terminateEntitiesOnShards(shardSet)
		}(mgr)
	}
	wg.Wait()

	if removed > 0 {
		s.cfg.Metrics.AddShards(s.cfg.Role, -removed)
	}
	s.stopSingletonsIfNeeded(true)
	s.cfg.Logger.Debug("unassigned shards", "shards", RenderShardIDs(shards))
}

// HandleSend delivers a binary unary/discard message from another pod to a local entity or topic.
func (s *Sharding) HandleSend(ctx context.Context, msg BinaryMessage) (BinaryReply, error) {
	mgr, err := s.lookupManager(msg.EntityType, msg.EntityID)
	if err != nil {
		var nm *EntityNotManagedByThisPodError
		if errors.As(err, &nm) {
			return BinaryReply{Kind: ReplyEntityNotManagedByThisPod}, nil
		}
		return BinaryReply{}, err
	}
	return mgr.receiveUnary(ctx, msg), nil
}

// HandleSendStream delivers an ordered stream of fire-and-forget messages to a local entity.
func (s *Sharding) HandleSendStream(ctx context.Context, msgs *Stream[BinaryMessage]) (BinaryReply, error) {
	defer func() {
		if msgs != nil {
			_ = msgs.Close()
		}
	}()
	for {
		msg, err := msgs.Next(ctx)
		if errors.Is(err, io.EOF) {
			return BinaryReply{Kind: ReplySuccess}, nil
		}
		if err != nil {
			return BinaryReply{}, err
		}
		reply, sendErr := s.HandleSend(ctx, msg)
		if sendErr != nil {
			return BinaryReply{}, sendErr
		}
		if reply.Kind != ReplySuccess {
			return reply, nil
		}
	}
}

// HandleSendStreamAndReceiveStream handles a streaming or duplex request from a remote pod.
func (s *Sharding) HandleSendStreamAndReceiveStream(ctx context.Context, msgs *Stream[BinaryMessage]) (*Stream[BinaryReply], error) {
	if msgs == nil {
		return EmptyStream[BinaryReply](), nil
	}
	first, err := msgs.Next(ctx)
	if errors.Is(err, io.EOF) {
		return EmptyStream[BinaryReply](), nil
	}
	if err != nil {
		return nil, err
	}

	mgr, lookupErr := s.lookupManager(first.EntityType, first.EntityID)
	if lookupErr != nil {
		_ = msgs.Close()
		var nm *EntityNotManagedByThisPodError
		if errors.As(lookupErr, &nm) {
			return StreamFromSlice([]BinaryReply{{Kind: ReplyEntityNotManagedByThisPod}}), nil
		}
		return nil, lookupErr
	}
	return mgr.receiveStream(ctx, first, msgs), nil
}

// GetPodAddress returns the pod currently hosting entityID for recipient, if assigned.
func (s *Sharding) GetPodAddress(recipient Recipient, entityID string) (PodAddress, bool) {
	shardID := s.GetShardID(recipient, entityID)
	s.assignMu.Lock()
	addr, ok := s.shardAssignments[shardID]
	s.assignMu.Unlock()
	return addr, ok
}

// IsEntityOnLocalShards reports whether entityID's shard is currently assigned to this pod.
func (s *Sharding) IsEntityOnLocalShards(recipient Recipient, entityID string) bool {
	addr, ok := s.GetPodAddress(recipient, entityID)
	return ok && addr == s.address
}

// GetAssignments returns a copy of the cached shard assignments map.
func (s *Sharding) GetAssignments() map[ShardID]PodAddress {
	s.assignMu.Lock()
	defer s.assignMu.Unlock()
	return maps.Clone(s.shardAssignments)
}

// ThisPodAssignments returns the sorted shard IDs currently assigned to this pod.
func (s *Sharding) ThisPodAssignments() []ShardID {
	s.assignMu.Lock()
	defer s.assignMu.Unlock()
	var ids []ShardID
	for id, addr := range s.shardAssignments {
		if addr == s.address {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// GetPods returns all pod addresses currently owning at least one shard.
func (s *Sharding) GetPods() []PodAddress {
	s.assignMu.Lock()
	defer s.assignMu.Unlock()
	seen := make(map[PodAddress]struct{})
	out := make([]PodAddress, 0)
	for _, addr := range s.shardAssignments {
		if _, ok := seen[addr]; !ok {
			seen[addr] = struct{}{}
			out = append(out, addr)
		}
	}
	return out
}

// GetRegisteredPods queries Storage for all registered pods across roles.
func (s *Sharding) GetRegisteredPods(ctx context.Context) ([]Pod, error) {
	return s.storage.GetPods(ctx)
}

// LocalEntities returns the IDs of all entities of recipient currently running on this pod.
func (s *Sharding) LocalEntities(recipient Recipient) []string {
	s.entitiesMu.RLock()
	mgr := s.entityStates[recipient.Name()]
	s.entitiesMu.RUnlock()
	if mgr == nil {
		return nil
	}
	return mgr.entityIDs()
}

// PassivateLocalEntity requests an asynchronous graceful passivation for a local entity.
func (s *Sharding) PassivateLocalEntity(recipient Recipient, entityID string) {
	s.entitiesMu.RLock()
	mgr := s.entityStates[recipient.Name()]
	s.entitiesMu.RUnlock()
	if mgr != nil {
		mgr.terminateEntity(entityID)
	}
}

// SubscribeRegistrationEvents subscribes to local entity/topic/singleton registration events.
func (s *Sharding) SubscribeRegistrationEvents(ctx context.Context) <-chan RegistrationEvent {
	return s.regEvents.Subscribe(ctx)
}

// RegisterEntity registers an EntityTypeKey and returns an unregister function that stops its entities.
func RegisterEntity[Msg any](
	s *Sharding,
	typeKey *EntityTypeKey[Msg],
	behavior BehaviorFunc[Msg],
	opts ...EntityOptions[Msg],
) (func(), error) {
	var opt EntityOptions[Msg]
	if len(opts) > 0 {
		opt = opts[0]
	} else {
		opt = DefaultEntityOptions[Msg]()
	}
	unreg, err := registerRecipient(s, typeKey, behavior, opt)
	if err != nil {
		return nil, err
	}
	s.regEvents.Publish(RegistrationEvent{Kind: EventEntityRegistered, Name: typeKey.Name()})
	return unreg, nil
}

// RegisterTopic registers a TopicTypeKey and returns an unregister function.
func RegisterTopic[Msg any](
	s *Sharding,
	topicKey *TopicTypeKey[Msg],
	behavior BehaviorFunc[Msg],
	opts ...EntityOptions[Msg],
) (func(), error) {
	var opt EntityOptions[Msg]
	if len(opts) > 0 {
		opt = opts[0]
	} else {
		opt = DefaultEntityOptions[Msg]()
	}
	unreg, err := registerRecipient(s, topicKey, behavior, opt)
	if err != nil {
		return nil, err
	}
	s.regEvents.Publish(RegistrationEvent{Kind: EventTopicRegistered, Name: topicKey.Name()})
	return unreg, nil
}

func registerRecipient[Msg any](
	s *Sharding,
	recipient recipientType[Msg],
	behavior BehaviorFunc[Msg],
	opt EntityOptions[Msg],
) (func(), error) {
	s.entitiesMu.Lock()
	if existing, ok := s.entityStates[recipient.Name()]; ok && existing != nil {
		s.entitiesMu.Unlock()
		return nil, fmt.Errorf("entity or topic type %s is already registered, names must be unique", recipient.Name())
	}
	mgr := newEntityManager(recipient, behavior, s, s.cfg, opt)
	s.entityStates[recipient.Name()] = mgr
	s.entitiesMu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			mgr.close()
			s.entitiesMu.Lock()
			if cur, ok := s.entityStates[recipient.Name()]; ok && cur == mgr {
				s.entityStates[recipient.Name()] = nil
			}
			s.entitiesMu.Unlock()
		})
	}, nil
}

func (s *Sharding) lookupManager(entityType, entityID string) (entityManagerAny, error) {
	s.entitiesMu.RLock()
	mgr, ok := s.entityStates[entityType]
	s.entitiesMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("entity type %s was not registered", entityType)
	}
	if mgr == nil {
		return nil, &EntityNotManagedByThisPodError{EntityID: entityID}
	}
	return mgr, nil
}

func (s *Sharding) startRefreshAssignments(readyCh chan struct{}) {
	s.spawn(func(ctx context.Context) {
		var readyOnce sync.Once
		signalReady := func() {
			readyOnce.Do(func() {
				close(readyCh)
			})
		}

		initialized := false
		for {
			if ctx.Err() != nil {
				return
			}
			var err error
			if !initialized {
				err = s.replaceAssignments(ctx)
				if err == nil {
					initialized = true
					signalReady()
				}
			} else {
				var snap map[ShardID]*PodAddress
				snap, err = s.managerClient.GetAssignments(ctx, s.cfg.Role)
				if err == nil {
					s.updateAssignments(snap, nil)
				}
			}

			if err == nil {
				var watchCh <-chan AssignmentsEvent
				watchCh, err = s.storage.WatchAssignments(ctx, s.cfg.Role)
				if err == nil {
				watchLoop:
					for {
						select {
						case <-ctx.Done():
							return
						case ev, ok := <-watchCh:
							if !ok {
								err = errors.New("assignments watch channel closed")
								break watchLoop
							}
							if ev.Err != nil {
								err = ev.Err
								break watchLoop
							}
							s.updateAssignments(ev.Assignments, nil)
						}
					}
				}
			}

			if ctx.Err() != nil {
				return
			}
			s.cfg.Logger.Warn("failed to get or watch shard assignments, retrying", "err", err)
			timer := time.NewTimer(s.cfg.RefreshAssignmentsRetryInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
		}
	})
}

func (s *Sharding) replaceAssignments(ctx context.Context) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.assignMu.Lock()
		beforeOwn := s.ownAssignmentsLocked(s.shardAssignments)
		s.assignMu.Unlock()

		snapOpt, err := s.managerClient.GetAssignments(ctx, s.cfg.Role)
		if err != nil {
			return err
		}
		next := make(map[ShardID]PodAddress, len(snapOpt))
		for id, addr := range snapOpt {
			if addr != nil {
				next[id] = *addr
			}
		}

		s.assignMu.Lock()
		curOwn := s.ownAssignmentsLocked(s.shardAssignments)
		if maps.Equal(curOwn, beforeOwn) {
			s.shardAssignments = next
			s.assignmentsVersion++
			ownCount := len(s.ownAssignmentsLocked(next))
			s.assignMu.Unlock()

			s.cfg.Metrics.SetShards(s.cfg.Role, ownCount)
			s.cfg.Logger.Debug("received initial shard assignments", "count", len(next))
			return nil
		}
		s.assignMu.Unlock()
	}
}

func (s *Sharding) updateAssignments(assignmentsOpt map[ShardID]*PodAddress, expectedVersion *uint64) {
	shuttingDown := s.isShuttingDown.Load()

	s.assignMu.Lock()
	if expectedVersion != nil && *expectedVersion != s.assignmentsVersion {
		s.assignMu.Unlock()
		return
	}
	next := make(map[ShardID]PodAddress, len(assignmentsOpt))
	for id, addr := range assignmentsOpt {
		if addr != nil && *addr != s.address {
			next[id] = *addr
		}
	}
	removed := 0
	for id, addr := range s.shardAssignments {
		if addr != s.address {
			continue
		}
		remoteOwner := assignmentsOpt[id]
		if !shuttingDown || (remoteOwner != nil && *remoteOwner == s.address) {
			next[id] = s.address
		} else {
			removed++
		}
	}
	s.shardAssignments = next
	s.assignmentsVersion++
	s.assignMu.Unlock()

	if removed > 0 {
		s.cfg.Metrics.AddShards(s.cfg.Role, -removed)
		s.spawn(func(context.Context) {
			s.stopSingletonsIfNeeded(true)
		})
		s.cfg.Logger.Debug("removed shards taken back by Shard Manager", "count", removed)
	}
}

func (s *Sharding) refreshStaleAssignments() {
	now := time.Now()
	s.staleMu.Lock()
	if now.Sub(s.lastStaleRefresh) < s.cfg.RefreshAssignmentsRetryInterval {
		s.staleMu.Unlock()
		return
	}
	s.lastStaleRefresh = now
	s.staleMu.Unlock()

	s.spawn(func(ctx context.Context) {
		s.assignMu.Lock()
		ver := s.assignmentsVersion
		s.assignMu.Unlock()

		snap, err := s.storage.GetAssignments(ctx, s.cfg.Role)
		if err != nil {
			return
		}
		s.updateAssignments(snap, &ver)
	})
}

func (s *Sharding) ownAssignmentsLocked(m map[ShardID]PodAddress) map[ShardID]PodAddress {
	out := make(map[ShardID]PodAddress)
	for id, addr := range m {
		if addr == s.address {
			out[id] = addr
		}
	}
	return out
}

func (s *Sharding) reportUnhealthy(pod PodAddress) {
	now := time.Now()
	s.unhealthyMu.Lock()
	if now.Sub(s.lastUnhealthySent) < s.cfg.UnhealthyPodReportInterval {
		s.unhealthyMu.Unlock()
		return
	}
	s.lastUnhealthySent = now
	s.unhealthyMu.Unlock()

	s.spawn(func(ctx context.Context) {
		reqCtx, cancel := context.WithTimeout(ctx, s.cfg.ShardManagerTimeout)
		defer cancel()
		if err := s.managerClient.NotifyUnhealthyPod(reqCtx, pod); err != nil {
			s.cfg.Logger.Debug("failed to notify unhealthy pod", "pod", pod, "err", err)
		}
	})
}

func (s *Sharding) isLocal(pod PodAddress) bool {
	return pod == s.address && !s.cfg.SimulateRemotePods
}

func (s *Sharding) podOf(ctx context.Context, recipient Recipient, entityID string) (PodAddress, error) {
	shardID := s.GetShardID(recipient, entityID)
	if int(shardID) < 1 || int(shardID) > s.cfg.NumberOfShards {
		return PodAddress{}, &InvalidShardIDError{EntityID: entityID, ShardID: shardID}
	}

	for {
		s.assignMu.Lock()
		pod, ok := s.shardAssignments[shardID]
		s.assignMu.Unlock()
		if ok {
			return pod, nil
		}

		s.refreshStaleAssignments()
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return PodAddress{}, ctx.Err()
		case <-timer.C:
		}
	}
}

func (s *Sharding) fromTransportError(err error) error {
	var pu *PodUnavailableError
	var nm *EntityNotManagedByThisPodError
	switch {
	case errors.As(err, &pu) || errors.Is(err, ErrPodUnavailable):
		if pu != nil {
			s.reportUnhealthy(pu.Pod)
		}
		return &retryableError{err: err}
	case errors.As(err, &nm) || errors.Is(err, ErrEntityNotManagedByThisPod):
		return &retryableError{err: err}
	case IsClusterError(err):
		return err
	default:
		return &TransportError{Message: err.Error(), Err: err}
	}
}

func decodeReplyGeneric(
	reply BinaryReply,
	decodeValue func([]byte) (any, error),
	decodeError func([]byte) (error, error),
	entityType, entityID string,
	expectReply bool,
) (any, error) {
	switch reply.Kind {
	case ReplySuccess:
		if !expectReply {
			return nil, nil
		}
		v, err := decodeValue(reply.Body)
		if err != nil {
			return nil, &SerializationError{Action: "decode a reply", Err: err}
		}
		return v, nil
	case ReplyFailure:
		busErr, err := decodeError(reply.Body)
		if err != nil {
			return nil, &SerializationError{Action: "decode a failure", Err: err}
		}
		if busErr == nil {
			return nil, errors.New("entity returned empty error")
		}
		return nil, busErr
	case ReplyDefect:
		return nil, &EntityDefectError{Message: reply.Message}
	case ReplySerializationError:
		return nil, &SerializationError{Action: "remote codec", Err: errors.New(reply.Message)}
	case ReplyInterrupted:
		return nil, &EntityInterruptedError{EntityType: entityType, EntityID: entityID}
	case ReplyMailboxFull:
		return nil, &MailboxFullError{EntityType: entityType, EntityID: entityID}
	case ReplyDiscarded:
		return nil, &MessageDiscardedError{EntityType: entityType, EntityID: entityID}
	case ReplyEntityNotManagedByThisPod:
		return nil, &retryableError{err: &EntityNotManagedByThisPodError{EntityID: entityID}}
	default:
		return nil, &TransportError{Message: fmt.Sprintf("unexpected reply kind %d for %s %s", reply.Kind, entityType, entityID)}
	}
}

func (s *Sharding) spawn(fn func(context.Context)) {
	s.wgMu.RLock()
	if s.closed {
		s.wgMu.RUnlock()
		return
	}
	s.wg.Add(1)
	s.wgMu.RUnlock()
	go func() {
		defer s.wg.Done()
		fn(s.runCtx)
	}()
}
