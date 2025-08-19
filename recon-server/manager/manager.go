package manager

import (
	"sync"

	pb "recon/metrics"
)

// Agent는 등록된 클라이언트 에이전트를 나타냅니다.
type Agent struct {
	ID     string
	GroupID uint32
	Stream pb.MetricsService_MonitorServer
}

// Registry는 활성화된 에이전트들을 관리합니다.
type Registry struct {
	mu     sync.RWMutex
	agents map[string]*Agent
}

// NewRegistry는 새로운 Registry를 생성합니다.
func NewRegistry() *Registry {
	return &Registry{
		agents: make(map[string]*Agent),
	}
}

// Add는 새로운 에이전트를 레지스트리에 추가합니다.
func (r *Registry) Add(id string, groupID uint32, stream pb.MetricsService_MonitorServer) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.agents[id] = &Agent{
		ID:     id,
		GroupID: groupID,
		Stream: stream,
	}
}

// Remove는 레지스트리에서 에이전트를 제거합니다.
func (r *Registry) Remove(id string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.agents, id)
}

// AgentsByGroup은 특정 그룹에 속한 모든 에이전트의 복사본을 반환합니다.
func (r *Registry) AgentsByGroup(groupID uint32) []*Agent {
	r.mu.RLock()
	defer r.mu.RUnlock()

	list := make([]*Agent, 0)
	for _, agent := range r.agents {
		if agent.GroupID == groupID {
			list = append(list, agent)
		}
	}
	return list
}

// AllAgents는 현재 등록된 모든 에이전트의 복사본을 반환합니다.
func (r *Registry) AllAgents() []*Agent {
	r.mu.RLock()
	defer r.mu.RUnlock()

	list := make([]*Agent, 0, len(r.agents))
	for _, agent := range r.agents {
		list = append(list, agent)
	}
	return list
}