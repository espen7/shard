package manager

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/espen7/shard/internal/hub"
	"github.com/espen7/shard/internal/rebalance"
	"github.com/espen7/shard/pkg/shard"
)

// ShardManager coordinates pod membership and shard assignments across roles.
type ShardManager struct {
	cfg     Config
	storage shard.Storage
	pods    shard.Pods
	health  shard.PodsHealth
	events  *hub.Hub[shard.ShardingEvent]

	stateMu    sync.Mutex
	states     map[shard.Role]rebalance.State
	lastCounts map[shard.Role]map[shard.PodAddress]int

	locksMu        sync.Mutex
	rebalanceLocks map[shard.Role]*sync.Mutex
	persistLocks   map[shard.Role]*sync.Mutex
	podsPersistMu  sync.Mutex

	runCtx    context.Context
	runCancel context.CancelFunc
	wgMu      sync.RWMutex
	closed    bool
	wg        sync.WaitGroup
	closeOnce sync.Once
}

// Start recovers cluster state from Storage, filters dead pods via PodsHealth,
// starts background rebalancing and health-check loops, and returns a running ShardManager.
func Start(
	ctx context.Context,
	cfg Config,
	storage shard.Storage,
	pods shard.Pods,
	health shard.PodsHealth,
) (*ShardManager, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if storage == nil {
		return nil, fmt.Errorf("manager start: storage must not be nil")
	}
	if pods == nil {
		return nil, fmt.Errorf("manager start: pods must not be nil")
	}
	if health == nil {
		return nil, fmt.Errorf("manager start: health must not be nil")
	}

	oldPods, err := storage.GetPods(ctx)
	if err != nil {
		return nil, fmt.Errorf("manager start get pods: %w", err)
	}

	aliveSet := make(map[shard.PodAddress]shard.Pod, len(oldPods))
	var aliveMu sync.Mutex
	var healthWG sync.WaitGroup
	for _, p := range oldPods {
		healthWG.Add(1)
		go func(pod shard.Pod) {
			defer healthWG.Done()
			if health.IsAlive(ctx, pod) {
				aliveMu.Lock()
				aliveSet[pod.Address] = pod
				aliveMu.Unlock()
			}
		}(p)
	}
	healthWG.Wait()

	var deadPods []shard.Pod
	byRole := make(map[shard.Role][]shard.Pod)
	for _, p := range oldPods {
		byRole[p.Role] = append(byRole[p.Role], p)
		if _, ok := aliveSet[p.Address]; !ok {
			deadPods = append(deadPods, p)
		}
	}
	if len(deadPods) > 0 {
		cfg.Logger.Info("ignoring pods that are no longer alive", "pods", deadPods)
	}
	cfg.Logger.Info("recovered pods", "count", len(aliveSet))

	now := time.Now()
	initialStates := make(map[shard.Role]rebalance.State, len(byRole))
	for role, storedPods := range byRole {
		state := rebalance.NewState(cfg.NumberOfShards(role))
		for _, p := range storedPods {
			if _, ok := aliveSet[p.Address]; ok {
				state.Pods[p.Address] = rebalance.PodWithMetadata{Pod: p, RegisteredAt: now}
			}
		}

		oldAssignments, err := storage.GetAssignments(ctx, role)
		if err != nil {
			return nil, fmt.Errorf("manager start get assignments for role %s: %w", role, err)
		}
		var dropped []shard.ShardID
		for id, addr := range oldAssignments {
			if addr != nil {
				if _, ok := state.Pods[*addr]; ok {
					cp := *addr
					state.Shards[id] = &cp
				} else {
					dropped = append(dropped, id)
				}
			} else {
				state.Shards[id] = nil
			}
		}
		if len(dropped) > 0 {
			cfg.Logger.Warn("ignoring assignments for pods that are no longer alive", "role", role, "shards", shard.RenderShardIDs(dropped))
		}
		initialStates[role] = state
	}

	runCtx, runCancel := context.WithCancel(context.Background())
	m := &ShardManager{
		cfg:            cfg,
		storage:        storage,
		pods:           pods,
		health:         health,
		events:         hub.New[shard.ShardingEvent](128),
		states:         initialStates,
		lastCounts:     make(map[shard.Role]map[shard.PodAddress]int, len(initialStates)),
		rebalanceLocks: make(map[shard.Role]*sync.Mutex, len(initialStates)),
		persistLocks:   make(map[shard.Role]*sync.Mutex, len(initialStates)),
		runCtx:         runCtx,
		runCancel:      runCancel,
	}

	type initialRebalance struct {
		role        shard.Role
		immediately bool
	}
	pendingRebalances := make([]initialRebalance, 0, len(initialStates))
	m.stateMu.Lock()
	for role, state := range initialStates {
		m.recordGaugesLocked(role, state)
		pendingRebalances = append(pendingRebalances, initialRebalance{
			role:        role,
			immediately: len(state.UnassignedShards()) > 0,
		})
	}
	m.stateMu.Unlock()

	if err := m.persistPods(ctx); err != nil {
		cfg.Logger.Warn("failed to persist recovered pods on startup", "err", err)
	}

	// Event logger loop.
	evCh := m.events.Subscribe(runCtx)
	m.spawn(func(ctx context.Context) {
		for {
			select {
			case <-ctx.Done():
				return
			case ev, ok := <-evCh:
				if !ok {
					return
				}
				m.cfg.Logger.Info(ev.String())
			}
		}
	})

	// Initial rebalance for recovered roles.
	for _, pending := range pendingRebalances {
		m.spawn(func(ctx context.Context) {
			m.rebalance(ctx, pending.role, pending.immediately)
		})
	}

	// Periodic rebalance loop (per role concurrently so a slow role doesn't block others).
	m.spawn(func(ctx context.Context) {
		ticker := time.NewTicker(m.cfg.RebalanceInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				for _, role := range m.roles() {
					m.spawn(func(c context.Context) {
						m.rebalanceIfIdle(c, role)
					})
				}
			}
		}
	})

	// Periodic pod health check loop.
	m.spawn(func(ctx context.Context) {
		ticker := time.NewTicker(m.cfg.PodHealthCheckInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				m.checkAllPodsHealth(ctx)
			}
		}
	})

	cfg.Logger.Info("Shard Manager loaded")
	return m, nil
}

// Close stops background workers and persists the latest state to Storage within ShutdownPersistTimeout.
func (m *ShardManager) Close(ctx context.Context) error {
	var persistErr error
	m.closeOnce.Do(func() {
		m.wgMu.Lock()
		m.closed = true
		m.wgMu.Unlock()

		m.runCancel()
		m.wg.Wait()

		persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.cfg.ShutdownPersistTimeout)
		defer cancel()
		persistErr = m.persistAll(persistCtx)
		m.events.Close()
	})
	return persistErr
}

// GetAssignments returns the current shard assignments snapshot for role.
func (m *ShardManager) GetAssignments(role shard.Role) map[shard.ShardID]*shard.PodAddress {
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	state, ok := m.states[role]
	if !ok {
		return map[shard.ShardID]*shard.PodAddress{}
	}
	return cloneAssignments(state.Shards)
}

// SubscribeEvents returns a channel of ShardingEvents closed when ctx cancels or ShardManager closes.
func (m *ShardManager) SubscribeEvents(ctx context.Context) <-chan shard.ShardingEvent {
	return m.events.Subscribe(ctx)
}

// Register validates pod health, registers the pod under its role, and schedules rebalancing/persistence.
func (m *ShardManager) Register(ctx context.Context, pod shard.Pod) error {
	if !m.health.IsAlive(ctx, pod) {
		m.cfg.Logger.Warn("pod requested to register but is not alive, ignoring", "pod", pod)
		return fmt.Errorf("pod %s is not healthy, refusing to register", pod)
	}

	m.cfg.Logger.Info("registering pod", "pod", pod)
	now := time.Now()

	m.stateMu.Lock()
	replacedPod, replacedShards, hasReplaced := m.removePodLocked(pod.Address, func(meta rebalance.PodWithMetadata) bool {
		return meta.Pod.Role != pod.Role
	})
	state, ok := m.states[pod.Role]
	if !ok {
		state = rebalance.NewState(m.cfg.NumberOfShards(pod.Role))
	}
	state.Pods[pod.Address] = rebalance.PodWithMetadata{Pod: pod, RegisteredAt: now}
	m.states[pod.Role] = state
	m.recordGaugesLocked(pod.Role, state)
	hasUnassigned := len(state.UnassignedShards()) > 0
	m.stateMu.Unlock()

	if hasReplaced {
		m.announceUnregistered(replacedPod, replacedShards)
	}
	m.events.Publish(shard.ShardingEvent{Kind: shard.EventPodRegistered, Pod: pod})

	if hasUnassigned {
		m.spawn(func(c context.Context) {
			m.rebalance(c, pod.Role, false)
		})
	}

	// Ensure persistence completes even if caller cancels the register RPC midway.
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.cfg.ShutdownPersistTimeout)
	defer cancel()
	if err := m.persistPods(persistCtx); err != nil {
		return fmt.Errorf("persist pods on register: %w", err)
	}
	return nil
}

// Unregister removes the pod at addr and immediately rebalances its shards.
func (m *ShardManager) Unregister(ctx context.Context, addr shard.PodAddress) error {
	m.unregisterIf(addr, func(rebalance.PodWithMetadata) bool { return true })
	return nil
}

// NotifyUnhealthyPod probes a pod via PodsHealth and unregisters it if confirmed dead.
func (m *ShardManager) NotifyUnhealthyPod(ctx context.Context, addr shard.PodAddress) error {
	m.notifyUnhealthyPod(ctx, addr, false)
	return nil
}

// CheckAllPodsHealth checks all currently registered pods concurrently (parallelism 4).
func (m *ShardManager) CheckAllPodsHealth(ctx context.Context) error {
	m.checkAllPodsHealth(ctx)
	return nil
}

func (m *ShardManager) notifyUnhealthyPod(ctx context.Context, addr shard.PodAddress, ignoreMetric bool) {
	meta, ok := m.findPod(addr)
	if !ok {
		return
	}
	if !ignoreMetric {
		m.cfg.Metrics.IncPodHealthChecked(addr)
	}
	m.events.Publish(shard.ShardingEvent{Kind: shard.EventPodHealthChecked, Pod: meta.Pod})
	if !m.health.IsAlive(ctx, meta.Pod) {
		m.cfg.Logger.Warn("pod is not alive, unregistering", "pod", addr)
		// Match exact PodWithMetadata so a pod that re-registered at addr in the meantime stays.
		m.unregisterIf(addr, func(current rebalance.PodWithMetadata) bool {
			return current.Pod == meta.Pod && current.RegisteredAt.Equal(meta.RegisteredAt)
		})
	}
}

func (m *ShardManager) checkAllPodsHealth(ctx context.Context) {
	m.stateMu.Lock()
	var addrs []shard.PodAddress
	for _, state := range m.states {
		for addr := range state.Pods {
			addrs = append(addrs, addr)
		}
	}
	m.stateMu.Unlock()

	if len(addrs) == 0 {
		return
	}

	sem := make(chan struct{}, 4)
	var wg sync.WaitGroup
	for _, addr := range addrs {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return
		}
		wg.Add(1)
		go func(a shard.PodAddress) {
			defer wg.Done()
			defer func() { <-sem }()
			m.notifyUnhealthyPod(ctx, a, true)
		}(addr)
	}
	wg.Wait()
}

func (m *ShardManager) findPod(addr shard.PodAddress) (rebalance.PodWithMetadata, bool) {
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	for _, state := range m.states {
		if meta, ok := state.Pods[addr]; ok {
			return meta, true
		}
	}
	return rebalance.PodWithMetadata{}, false
}

func (m *ShardManager) unregisterIf(addr shard.PodAddress, match func(rebalance.PodWithMetadata) bool) {
	m.stateMu.Lock()
	pod, shards, ok := m.removePodLocked(addr, match)
	m.stateMu.Unlock()
	if !ok {
		return
	}

	m.announceUnregistered(pod, shards)
	m.spawn(func(ctx context.Context) {
		if err := m.persistPods(ctx); err != nil {
			m.cfg.Logger.Warn("failed to persist pods after unregister", "pod", addr, "err", err)
		}
	})
}

func (m *ShardManager) removePodLocked(
	addr shard.PodAddress,
	match func(rebalance.PodWithMetadata) bool,
) (shard.Pod, []shard.ShardID, bool) {
	for role, state := range m.states {
		meta, ok := state.Pods[addr]
		if !ok || !match(meta) {
			continue
		}
		var shards []shard.ShardID
		for id, assigned := range state.Shards {
			if assigned != nil && *assigned == addr {
				shards = append(shards, id)
				state.Shards[id] = nil
			}
		}
		slices.Sort(shards)
		delete(state.Pods, addr)
		m.states[role] = state
		m.recordGaugesLocked(role, state)
		return meta.Pod, shards, true
	}
	return shard.Pod{}, nil, false
}

func (m *ShardManager) announceUnregistered(pod shard.Pod, unassignments []shard.ShardID) {
	m.cfg.Logger.Info("unregistered pod", "pod", pod.Address)
	m.events.Publish(shard.ShardingEvent{Kind: shard.EventPodUnregistered, Pod: pod})
	if len(unassignments) > 0 {
		m.events.Publish(shard.ShardingEvent{
			Kind:       shard.EventShardsUnassigned,
			PodAddress: pod.Address,
			Role:       pod.Role,
			Shards:     unassignments,
		})
		m.spawn(func(ctx context.Context) {
			if err := m.persistAssignments(ctx, pod.Role); err != nil {
				m.cfg.Logger.Warn("failed to persist assignments after unregister", "role", pod.Role, "err", err)
			}
		})
	}
	m.spawn(func(ctx context.Context) {
		m.rebalance(ctx, pod.Role, true)
	})
}

func (m *ShardManager) rebalance(ctx context.Context, role shard.Role, rebalanceImmediately bool) {
	mu := m.rebalanceLock(role)
	mu.Lock()
	defer mu.Unlock()
	m.rebalanceWithPermit(ctx, role, rebalanceImmediately)
}

func (m *ShardManager) rebalanceIfIdle(ctx context.Context, role shard.Role) {
	mu := m.rebalanceLock(role)
	if !mu.TryLock() {
		return
	}
	defer mu.Unlock()
	m.rebalanceWithPermit(ctx, role, false)
}

func (m *ShardManager) rebalanceWithPermit(ctx context.Context, role shard.Role, rebalanceImmediately bool) {
	if ctx.Err() != nil {
		return
	}
	state := m.snapshotState(role)

	var assignments, unassignments map[shard.PodAddress][]shard.ShardID
	if rebalanceImmediately || len(state.UnassignedShards()) > 0 {
		assignments, unassignments = rebalance.DecideAssignmentsForUnassigned(state)
	} else {
		assignments, unassignments = rebalance.DecideAssignmentsForUnbalanced(state, m.cfg.RebalanceRate, nil)
	}

	areChanges := len(assignments) > 0 || len(unassignments) > 0
	if !areChanges {
		return
	}

	m.cfg.Logger.Debug("rebalancing role", "role", role, "immediately", rebalanceImmediately)
	m.cfg.Metrics.IncRebalances(role)

	// Ping all involved pods first to avoid slow unassign/assign calls to dead pods.
	involvedPods := make(map[shard.PodAddress]struct{}, len(assignments)+len(unassignments))
	for addr := range assignments {
		involvedPods[addr] = struct{}{}
	}
	for addr := range unassignments {
		involvedPods[addr] = struct{}{}
	}

	failedPinged := make(map[shard.PodAddress]struct{})
	var pingMu sync.Mutex
	var pingWG sync.WaitGroup
	for addr := range involvedPods {
		pingWG.Add(1)
		go func(pod shard.PodAddress) {
			defer pingWG.Done()
			pingCtx, cancel := context.WithTimeout(ctx, m.cfg.PingTimeout)
			defer cancel()
			if err := m.pods.Ping(pingCtx, pod); err != nil {
				pingMu.Lock()
				failedPinged[pod] = struct{}{}
				pingMu.Unlock()
			}
		}(addr)
	}
	pingWG.Wait()

	if ctx.Err() != nil {
		return
	}

	shardsToRemove := make(map[shard.ShardID]struct{})
	for addr := range failedPinged {
		for _, id := range assignments[addr] {
			shardsToRemove[id] = struct{}{}
		}
		for _, id := range unassignments[addr] {
			shardsToRemove[id] = struct{}{}
		}
	}

	readyAssignments := filterMoves(assignments, nil, shardsToRemove)
	readyUnassignments := filterMoves(unassignments, nil, shardsToRemove)

	// Unassign first to guarantee single ownership before assigning elsewhere.
	failedUnassignments := m.moveShards(ctx, role, readyUnassignments, false)
	failedUnassignedPods := make(map[shard.PodAddress]struct{}, len(failedUnassignments))
	failedUnassignedShards := make(map[shard.ShardID]struct{})
	for addr, shards := range failedUnassignments {
		failedUnassignedPods[addr] = struct{}{}
		for _, id := range shards {
			failedUnassignedShards[id] = struct{}{}
		}
	}

	filteredAssignments := filterMoves(readyAssignments, failedUnassignedPods, failedUnassignedShards)
	failedAssignments := m.moveShards(ctx, role, filteredAssignments, true)

	failedPods := make(map[shard.PodAddress]struct{}, len(failedPinged)+len(failedUnassignedPods)+len(failedAssignments))
	for addr := range failedPinged {
		failedPods[addr] = struct{}{}
	}
	for addr := range failedUnassignedPods {
		failedPods[addr] = struct{}{}
	}
	for addr := range failedAssignments {
		failedPods[addr] = struct{}{}
	}

	if len(failedPods) > 0 {
		m.cfg.Logger.Warn("failed to rebalance pods", "role", role, "pods", failedPods)
		for addr := range failedPods {
			m.spawn(func(c context.Context) {
				m.notifyUnhealthyPod(c, addr, false)
			})
		}
		if rebalanceImmediately {
			m.spawn(func(c context.Context) {
				timer := time.NewTimer(m.cfg.RebalanceRetryInterval)
				defer timer.Stop()
				select {
				case <-c.Done():
					return
				case <-timer.C:
					m.rebalance(c, role, rebalanceImmediately)
				}
			})
		}
	}

	if err := m.persistAssignments(ctx, role); err != nil {
		m.cfg.Logger.Warn("failed to persist assignments after rebalance", "role", role, "err", err)
	}
}

func (m *ShardManager) moveShards(
	ctx context.Context,
	role shard.Role,
	moves map[shard.PodAddress][]shard.ShardID,
	assign bool,
) map[shard.PodAddress][]shard.ShardID {
	if len(moves) == 0 {
		return nil
	}
	failed := make(map[shard.PodAddress][]shard.ShardID)
	var failedMu sync.Mutex
	var wg sync.WaitGroup

	for addr, shards := range moves {
		wg.Add(1)
		go func(podAddr shard.PodAddress, shardIDs []shard.ShardID) {
			defer wg.Done()
			var err error
			if assign {
				err = m.pods.AssignShards(ctx, podAddr, role, shardIDs)
			} else {
				err = m.pods.UnassignShards(ctx, podAddr, role, shardIDs)
			}
			if err != nil {
				failedMu.Lock()
				failed[podAddr] = shardIDs
				failedMu.Unlock()
				return
			}

			var target *shard.PodAddress
			if assign {
				cp := podAddr
				target = &cp
			}

			// Update state once the pod RPC succeeded unless the assigned pod left meanwhile.
			m.stateMu.Lock()
			state, ok := m.states[role]
			var changed []shard.ShardID
			var updated bool
			if ok && (target == nil || hasPod(state, *target)) {
				updated = true
				for _, id := range shardIDs {
					cur, exists := state.Shards[id]
					if exists && !podAddrPtrEqual(cur, target) {
						changed = append(changed, id)
						if target != nil {
							cp := *target
							state.Shards[id] = &cp
						} else {
							state.Shards[id] = nil
						}
					}
				}
				m.states[role] = state
				m.recordGaugesLocked(role, state)
			}
			m.stateMu.Unlock()

			if !updated {
				failedMu.Lock()
				failed[podAddr] = shardIDs
				failedMu.Unlock()
				return
			}

			if len(changed) > 0 {
				kind := shard.EventShardsUnassigned
				if assign {
					kind = shard.EventShardsAssigned
				}
				m.events.Publish(shard.ShardingEvent{
					Kind:       kind,
					PodAddress: podAddr,
					Role:       role,
					Shards:     changed,
				})
			}
		}(addr, shards)
	}
	wg.Wait()
	return failed
}

func (m *ShardManager) snapshotState(role shard.Role) rebalance.State {
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	if state, ok := m.states[role]; ok {
		return state.Clone()
	}
	return rebalance.NewState(m.cfg.NumberOfShards(role))
}

func (m *ShardManager) roles() []shard.Role {
	m.stateMu.Lock()
	defer m.stateMu.Unlock()
	out := make([]shard.Role, 0, len(m.states))
	for role := range m.states {
		out = append(out, role)
	}
	return out
}

func (m *ShardManager) persistAssignments(ctx context.Context, role shard.Role) error {
	mu := m.persistLock(role)
	mu.Lock()
	defer mu.Unlock()
	return m.withRetry(ctx, func() error {
		assignments := m.GetAssignments(role)
		return m.storage.SaveAssignments(ctx, role, assignments)
	})
}

func (m *ShardManager) persistPods(ctx context.Context) error {
	m.podsPersistMu.Lock()
	defer m.podsPersistMu.Unlock()
	return m.withRetry(ctx, func() error {
		m.stateMu.Lock()
		var pods []shard.Pod
		for _, state := range m.states {
			for _, meta := range state.Pods {
				pods = append(pods, meta.Pod)
			}
		}
		m.stateMu.Unlock()
		return m.storage.SavePods(ctx, pods)
	})
}

func (m *ShardManager) persistAll(ctx context.Context) error {
	roles := m.roles()
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		errMu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		errMu.Unlock()
	}

	for _, role := range roles {
		wg.Add(1)
		go func(r shard.Role) {
			defer wg.Done()
			if err := m.persistAssignments(ctx, r); err != nil {
				m.cfg.Logger.Warn("failed to persist assignments on shutdown", "role", r, "err", err)
				recordErr(err)
			}
		}(role)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := m.persistPods(ctx); err != nil {
			m.cfg.Logger.Warn("failed to persist pods on shutdown", "err", err)
			recordErr(err)
		}
	}()
	wg.Wait()
	return firstErr
}

func (m *ShardManager) withRetry(ctx context.Context, fn func() error) error {
	var err error
	for attempt := 0; attempt <= m.cfg.PersistRetryCount; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		err = fn()
		if err == nil {
			return nil
		}
		if attempt == m.cfg.PersistRetryCount {
			break
		}
		timer := time.NewTimer(m.cfg.PersistRetryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}

func (m *ShardManager) recordGaugesLocked(role shard.Role, state rebalance.State) {
	m.cfg.Metrics.SetPods(role, len(state.Pods))
	m.cfg.Metrics.SetUnassignedShards(role, len(state.UnassignedShards()))

	prev := m.lastCounts[role]
	next := make(map[shard.PodAddress]int, len(state.Pods))
	for addr, shards := range state.ShardsPerPod() {
		next[addr] = len(shards)
	}
	for addr, count := range next {
		if prevCount, ok := prev[addr]; !ok || prevCount != count {
			m.cfg.Metrics.SetAssignedShards(role, addr, count)
		}
	}
	for addr := range prev {
		if _, ok := next[addr]; !ok {
			m.cfg.Metrics.SetAssignedShards(role, addr, 0)
		}
	}
	m.lastCounts[role] = next
}

func (m *ShardManager) rebalanceLock(role shard.Role) *sync.Mutex {
	m.locksMu.Lock()
	defer m.locksMu.Unlock()
	mu, ok := m.rebalanceLocks[role]
	if !ok {
		mu = &sync.Mutex{}
		m.rebalanceLocks[role] = mu
	}
	return mu
}

func (m *ShardManager) persistLock(role shard.Role) *sync.Mutex {
	m.locksMu.Lock()
	defer m.locksMu.Unlock()
	mu, ok := m.persistLocks[role]
	if !ok {
		mu = &sync.Mutex{}
		m.persistLocks[role] = mu
	}
	return mu
}

func (m *ShardManager) spawn(fn func(context.Context)) {
	m.wgMu.RLock()
	if m.closed {
		m.wgMu.RUnlock()
		return
	}
	m.wg.Add(1)
	m.wgMu.RUnlock()
	go func() {
		defer m.wg.Done()
		fn(m.runCtx)
	}()
}

func filterMoves(
	src map[shard.PodAddress][]shard.ShardID,
	excludedPods map[shard.PodAddress]struct{},
	excludedShards map[shard.ShardID]struct{},
) map[shard.PodAddress][]shard.ShardID {
	out := make(map[shard.PodAddress][]shard.ShardID)
	for addr, shards := range src {
		if _, skipPod := excludedPods[addr]; skipPod {
			continue
		}
		var kept []shard.ShardID
		for _, id := range shards {
			if _, skipShard := excludedShards[id]; !skipShard {
				kept = append(kept, id)
			}
		}
		if len(kept) > 0 {
			out[addr] = kept
		}
	}
	return out
}

func cloneAssignments(src map[shard.ShardID]*shard.PodAddress) map[shard.ShardID]*shard.PodAddress {
	out := make(map[shard.ShardID]*shard.PodAddress, len(src))
	for id, addr := range src {
		if addr != nil {
			cp := *addr
			out[id] = &cp
		} else {
			out[id] = nil
		}
	}
	return out
}

func hasPod(state rebalance.State, addr shard.PodAddress) bool {
	_, ok := state.Pods[addr]
	return ok
}

func podAddrPtrEqual(a, b *shard.PodAddress) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}
