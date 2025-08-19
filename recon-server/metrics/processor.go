package metrics

import (
	"database/sql"
	"log"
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

	// 무락 큐 방식
	metricChan       chan MetricBatchItem
	metricSeriesChan chan MetricSeriesBatchItem

	// 배치 처리 설정
	batchSize     int
	flushInterval time.Duration
}

// NewProcessor는 새로운 Processor 인스턴스를 생성합니다.
func NewProcessor(db *sql.DB) *Processor {
	p := &Processor{
		Db:               db,
		batchSize:        1000,                                    // 1000개씩 배치 처리
		flushInterval:    1 * time.Second,                         // 1초마다 강제 플러시
		metricChan:       make(chan MetricBatchItem, 10000),       // 10K 버퍼
		metricSeriesChan: make(chan MetricSeriesBatchItem, 10000), // 10K 버퍼
	}

	// 백그라운드에서 큐 처리 및 배치 작업
	go p.startBatchProcessor()

	return p
}

// Process는 수신된 범용 메트릭을 큐에 추가합니다 (락 없음).
func (p *Processor) Process(agentID string, m *pb.Metric) {
	item := MetricBatchItem{
		AgentID:    agentID,
		MetricName: m.GetName(),
		Value:      m.GetValue(),
	}

	// 큐가 가득 찬 경우 메트릭 드롭 (백프레셔 방지)
	select {
	case p.metricChan <- item:
		// 성공적으로 큐에 추가
	default:
		log.Printf("Metric queue full, dropping metric from agent %s", agentID)
	}
}

// ProcessMetricSeries는 수신된 레이블된 메트릭 시리즈를 큐에 추가합니다 (락 없음).
func (p *Processor) ProcessMetricSeries(agentID string, ms *pb.MetricSeries) {
	// 각 레이블된 값을 개별적으로 큐에 추가
	for _, lv := range ms.GetValues() {
		item := MetricSeriesBatchItem{
			AgentID:    agentID,
			MetricName: ms.GetName(),
			Label:      lv.GetLabel(),
			Value:      lv.GetValue(),
		}

		// 큐가 가득 찬 경우 메트릭 드롭 (백프레셔 방지)
		select {
		case p.metricSeriesChan <- item:
			// 성공적으로 큐에 추가
		default:
			log.Printf("Metric series queue full, dropping metric from agent %s", agentID)
		}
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

// startBatchProcessor는 큐에서 메트릭을 꺼내 배치 처리하는 고루틴을 시작합니다.
func (p *Processor) startBatchProcessor() {
	ticker := time.NewTicker(p.flushInterval)
	defer ticker.Stop()

	metricBatch := make([]MetricBatchItem, 0, p.batchSize)
	metricSeriesBatch := make([]MetricSeriesBatchItem, 0, p.batchSize)

	for {
		select {
		case <-ticker.C:
			// 1초마다 강제 플러시
			if len(metricBatch) > 0 {
				p.flushMetricBatch(metricBatch)
				metricBatch = metricBatch[:0] // 슬라이스 재사용
			}
			if len(metricSeriesBatch) > 0 {
				p.flushMetricSeriesBatch(metricSeriesBatch)
				metricSeriesBatch = metricSeriesBatch[:0] // 슬라이스 재사용
			}

		case item := <-p.metricChan:
			// 큐에서 메트릭 꺼내기
			metricBatch = append(metricBatch, item)

			// 1000개 쌓이면 즉시 플러시
			if len(metricBatch) >= p.batchSize {
				p.flushMetricBatch(metricBatch)
				metricBatch = metricBatch[:0] // 슬라이스 재사용
			}

		case item := <-p.metricSeriesChan:
			// 큐에서 메트릭 시리즈 꺼내기
			metricSeriesBatch = append(metricSeriesBatch, item)

			// 1000개 쌓이면 즉시 플러시
			if len(metricSeriesBatch) >= p.batchSize {
				p.flushMetricSeriesBatch(metricSeriesBatch)
				metricSeriesBatch = metricSeriesBatch[:0] // 슬라이스 재사용
			}
		}
	}
}

// flushMetricBatch는 메트릭 배치를 DB에 저장합니다.
func (p *Processor) flushMetricBatch(batch []MetricBatchItem) {
	if len(batch) == 0 {
		return
	}

	// 트랜잭션으로 배치 INSERT
	tx, err := p.Db.Begin()
	if err != nil {
		log.Printf("Failed to begin transaction for metric batch: %v", err)
		return
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare("INSERT INTO metrics (agent_id, metric_name, value) VALUES ($1, $2, $3)")
	if err != nil {
		log.Printf("Failed to prepare statement for metric batch: %v", err)
		return
	}
	defer stmt.Close()

	for _, item := range batch {
		_, err := stmt.Exec(item.AgentID, item.MetricName, item.Value)
		if err != nil {
			log.Printf("Failed to insert metric in batch: %v", err)
			// 개별 실패해도 계속 진행
		}
	}

	if err := tx.Commit(); err != nil {
		log.Printf("Failed to commit metric batch: %v", err)
	} else {
		log.Printf("Successfully inserted %d metrics", len(batch))
	}
}

// flushMetricSeriesBatch는 메트릭 시리즈 배치를 DB에 저장합니다.
func (p *Processor) flushMetricSeriesBatch(batch []MetricSeriesBatchItem) {
	if len(batch) == 0 {
		return
	}

	// 트랜잭션으로 배치 INSERT
	tx, err := p.Db.Begin()
	if err != nil {
		log.Printf("Failed to begin transaction for metric series batch: %v", err)
		return
	}
	defer tx.Rollback()

	stmt, err := tx.Prepare("INSERT INTO labeled_metrics (agent_id, metric_name, label, value) VALUES ($1, $2, $3, $4)")
	if err != nil {
		log.Printf("Failed to prepare statement for metric series batch: %v", err)
		return
	}
	defer stmt.Close()

	for _, item := range batch {
		_, err := stmt.Exec(item.AgentID, item.MetricName, item.Label, item.Value)
		if err != nil {
			log.Printf("Failed to insert metric series in batch: %v", err)
			// 개별 실패해도 계속 진행
		}
	}

	if err := tx.Commit(); err != nil {
		log.Printf("Failed to commit metric series batch: %v", err)
	} else {
		log.Printf("Successfully inserted %d metric series", len(batch))
	}
}
