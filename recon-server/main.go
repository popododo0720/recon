package main

import (
	"database/sql"
	"io"
	"log"
	"net"
	"time" // sync is no longer needed if agentIDMutex is removed

	"github.com/google/uuid"
	_ "github.com/lib/pq"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "recon/metrics"
	"recon/recon-server/manager"
	metricsprocessor "recon/recon-server/metrics"
)

// agentGroupMapping은 agent_id에 따른 group_id를 정의합니다.
// 여기에 없는 agent_id는 기본적으로 group_id 0에 할당됩니다.
var agentGroupMapping = map[string]uint32{
	// 예시:
	// "agent-1": 1, // agent-1은 그룹 1에 속함
	// "agent-2": 2, // agent-2는 그룹 2에 속함
}

// groupIntervals는 group_id에 따른 스크랩 주기를 정의합니다.
var groupIntervals = map[uint32]time.Duration{
	0: 15 * time.Second, // 기본 그룹: 5초마다 스크랩
}

// server는 gRPC 서버 구현체입니다.
type server struct {
	pb.UnimplementedMetricsServiceServer
	registry  *manager.Registry
	processor *metricsprocessor.Processor
}

// Monitor는 에이전트와의 양방향 스트림을 처리합니다.
func (s *server) Monitor(stream pb.MetricsService_MonitorServer) error {
	// 1. 첫 메시지는 반드시 RegisterRequest여야 합니다.
	msg, err := stream.Recv()
	if err != nil {
		return err
	}

	registerReq, ok := msg.GetEvent().(*pb.AgentToServer_RegisterRequest)
	if !ok {
		return status.Errorf(codes.InvalidArgument, "First message must be a RegisterRequest")
	}
	clientIP := registerReq.RegisterRequest.GetIpAddress()
	clientHostname := registerReq.RegisterRequest.GetHostname()

	var assignedAgentIDStr string
	var groupID uint32
	
	// 2. DB에서 기존 에이전트 ID 및 그룹 조회 또는 새로 생성
	row := s.processor.Db.QueryRow("SELECT agent_id, group_id FROM agents WHERE ip_address = $1 AND hostname = $2", clientIP, clientHostname)
	err = row.Scan(&assignedAgentIDStr, &groupID)

	if err == sql.ErrNoRows {
		// 새로운 에이전트: UUID 생성
		assignedAgentIDStr = uuid.New().String()
		
		// 3. group_id 결정 (agentGroupMapping에서 먼저 확인, 없으면 기본값 0)
		var ok bool
		groupID, ok = agentGroupMapping[assignedAgentIDStr]
		if !ok {
			groupID = 0 // 매핑에 없으면 기본 그룹 0으로 할당
		}
		
		log.Printf("New agent connected. Assigning new ID: %s, Group: %d (IP: %s, Host: %s)", assignedAgentIDStr, groupID, clientIP, clientHostname)
	} else if err != nil {
		log.Printf("Failed to query existing agent ID: %v", err)
		return err
	} else {
		// 기존 에이전트: 기존 ID와 그룹 사용
		log.Printf("Existing agent reconnected. Using ID: %s, Group: %d (IP: %s, Host: %s)", assignedAgentIDStr, groupID, clientIP, clientHostname)
	}

	// 4. 에이전트에게 할당된 ID 전송
	registerResp := &pb.ServerToAgent{
		Event: &pb.ServerToAgent_RegisterResponse{
			RegisterResponse: &pb.RegisterResponse{AgentId: assignedAgentIDStr},
		},
	}
	if err := stream.Send(registerResp); err != nil {
		log.Printf("Failed to send assigned agent ID to new agent: %v", err)
		return err
	}

	// 5. 에이전트를 레지스트리에 추가하고, 함수 종료 시 제거합니다.
	s.registry.Add(assignedAgentIDStr, groupID, stream)
	defer func() {
		s.registry.Remove(assignedAgentIDStr)
		s.processor.ProcessAgentDisconnect(assignedAgentIDStr)
	}()

	s.processor.ProcessAgentConnect(assignedAgentIDStr, clientIP, clientHostname, groupID)

	// 6. 에이전트로부터 오는 메트릭을 계속 수신합니다.
	for {
		msg, err := stream.Recv()
		st, ok := status.FromError(err)
		if ok && (st.Code() == codes.Canceled || st.Code() == codes.Unavailable) {
			log.Printf("Agent %s (Group %d) disconnected.", assignedAgentIDStr, groupID)
			return nil
		}
		if err == io.EOF {
			log.Printf("Agent %s (Group %d) disconnected.", assignedAgentIDStr, groupID)
			return nil
		}
		if err != nil {
			log.Printf("Error receiving from agent %s (Group %d): %v", assignedAgentIDStr, groupID, err)
			return err
		}

		if metric := msg.GetMetric(); metric != nil {
			s.processor.Process(assignedAgentIDStr, metric)
		} else if metricSeries := msg.GetMetricSeries(); metricSeries != nil {
			s.processor.ProcessMetricSeries(assignedAgentIDStr, metricSeries)
		}
	}
}

// runGroupScrapers는 각 그룹별 스크레이퍼 루프를 시작합니다.
func runGroupScrapers(registry *manager.Registry) {
	for groupID, interval := range groupIntervals {
		go func(gID uint32, ivl time.Duration) {
			ticker := time.NewTicker(ivl)
			defer ticker.Stop()
			log.Printf("Starting scraper for Group %d with interval %s", gID, ivl)

			for range ticker.C {
				agents := registry.AgentsByGroup(gID)
				if len(agents) == 0 {
					continue
				}

				for _, agent := range agents {
					go func(a *manager.Agent) {
						err := a.Stream.Send(&pb.ServerToAgent{
							Event: &pb.ServerToAgent_MetricRequest{
								MetricRequest: &pb.MetricRequestCommand{},
							},
						})
						if err != nil {
							log.Printf("Failed to send scrape request to agent %s (Group %d): %v", a.ID, a.GroupID, err)
						}
					}(agent)
				}
			}
		}(groupID, interval)
	}
}

func main() {
	// DB 연결 설정
	dbConnStr := "host=localhost port=5432 user=dbadmin password=dbadminpass dbname=recon sslmode=disable"
	db, err := sql.Open("postgres", dbConnStr)
	if err != nil {
		log.Fatalf("Failed to connect to database: %v", err)
	}
	defer db.Close()

	// DB 연결 확인
	err = db.Ping()
	if err != nil {
		log.Fatalf("Failed to ping database: %v", err)
	}
	log.Println("Successfully connected to database!")

	// 메트릭 프로세서 초기화
	processor := metricsprocessor.NewProcessor(db)

	lis, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	registry := manager.NewRegistry()
	runGroupScrapers(registry) // 그룹 스크레이퍼 시작

	grpcServer := grpc.NewServer()
	s := &server{registry: registry, processor: processor}
	pb.RegisterMetricsServiceServer(grpcServer, s)

	log.Println("gRPC server listening on :50051")
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
