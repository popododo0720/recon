package metrics

import (
	"database/sql"
	"log"
	"sync"
	"time"

	pb "recon/metrics"
)

// MetricBatchItem은 배치 처리를 위한 메트릭 아이템입니다.
type MetricBatchItem struct {
	AgentID    string
	MetricName string
	Value      float64
}

// MetricSeriesBatchItem은 배치 처리를 위한 메트릭 시리즈 아이템입니다.
type MetricSeriesBatchItem struct {
	AgentID    string
	MetricName string
	Label      string
	Value      float64
}

// Processor는 수신된 메트릭을 처리하고 데이터베이스에 저장합니다.
type Processor struct {
	Db *sql.DB
	
	// 배치 처리를 위한 버퍼들
	metricBatch       []MetricBatchItem
	metricSeriesBatch []MetricSeriesBatchItem
	batchMutex        sync.Mutex
	
	// 배치 처리 설정
	batchSize     int
	flushInterval time.Duration
}

// NewProcessor는 새로운 Processor 인스턴스를 생성합니다.
func NewProcessor(db *sql.DB) *Processor {
	return &Processor{Db: db}
}

// Process는 수신된 범용 메트릭을 처리하고 데이터베이스에 저장합니다.
func (p *Processor) Process(agentID string, m *pb.Metric) {
	// 데이터베이스에 삽입 (time 필드는 DB의 DEFAULT NOW()를 사용)
	_, err := p.Db.Exec(
		"INSERT INTO metrics (agent_id, metric_name, value) VALUES ($1, $2, $3)",
		agentID,
		m.GetName(),
		m.GetValue(),
	)
	if err != nil {
		log.Printf("Failed to insert metric into DB: %v", err)
	}
}

// ProcessMetricSeries는 수신된 레이블된 메트릭 시리즈를 처리하고 데이터베이스에 저장합니다.
func (p *Processor) ProcessMetricSeries(agentID string, ms *pb.MetricSeries) {
	// 데이터베이스에 삽입 (배치 삽입을 위해 트랜잭션 사용)
	tx, err := p.Db.Begin()
	if err != nil {
		log.Printf("Failed to begin transaction for metric series: %v", err)
		return
	}
	defer tx.Rollback() // 에러 발생 시 롤백

	stmt, err := tx.Prepare(
		"INSERT INTO labeled_metrics (agent_id, metric_name, label, value) VALUES ($1, $2, $3, $4)",
	)
	if err != nil {
		log.Printf("Failed to prepare statement for metric series: %v", err)
		return
	}
	defer stmt.Close()

	for _, lv := range ms.GetValues() {
		_, err := stmt.Exec(
			agentID,
			ms.GetName(),
			lv.GetLabel(),
			lv.GetValue(),
		)
		if err != nil {
			log.Printf("Failed to insert labeled metric into DB: %v", err)
			// 개별 삽입 실패 시에도 다른 메트릭은 계속 시도
		}
	}

	err = tx.Commit()
	if err != nil {
		log.Printf("Failed to commit transaction for metric series: %v", err)
	}
}

// ProcessAgentConnect는 에이전트 연결 이벤트를 처리합니다.
func (p *Processor) ProcessAgentConnect(agentID, ipAddress, hostname string, groupID uint32) {
	log.Printf("Agent connected: %s (IP: %s, Host: %s, Group: %d)", agentID, ipAddress, hostname, groupID)
	_, err := p.Db.Exec(
		"INSERT INTO agents (agent_id, ip_address, hostname, group_id, is_connected) VALUES ($1, $2, $3, $4, TRUE) ON CONFLICT (agent_id) DO UPDATE SET ip_address = $2, hostname = $3, group_id = $4, is_connected = TRUE, updated_at = DATE_TRUNC('second', NOW())",
		agentID,
		ipAddress,
		hostname,
		groupID,
	)
	if err != nil {
		log.Printf("Failed to update agent connection status for %s: %v", agentID, err)
	}
}

// ProcessAgentDisconnect는 에이전트 연결 해제 이벤트를 처리합니다.
func (p *Processor) ProcessAgentDisconnect(agentID string) {
	log.Printf("Agent disconnected: %s", agentID)
	_, err := p.Db.Exec(
		"UPDATE agents SET is_connected = FALSE WHERE agent_id = $1",
		agentID,
	)
	if err != nil {
		log.Printf("Failed to update agent disconnection status for %s: %v", agentID, err)
	}
}
