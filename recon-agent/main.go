package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	pb "recon/metrics"
	"recon/recon-agent/collectors"
)

// App은 에이전트의 모든 구성요소를 가집니다.
type App struct {
	client     pb.MetricsServiceClient
	collectors []collectors.Collector
	agentID    string
	agentIP    string // 에이전트 자신의 IP
	serverIP   string // 송신할 서버 IP
	hostname   string
}

func main() {
	agentIPArg := flag.String("i", "", "Agent's own IP address")
	serverIPArg := flag.String("a", "", "Server IP address to send metrics to")
	flag.Parse()

	hostname, err := os.Hostname()
	if err != nil {
		log.Printf("Failed to get hostname: %v", err)
		hostname = "unknown"
	}

	if *agentIPArg == "" {
		log.Fatalf("Agent IP address must be provided using -i flag.")
	}
	if *serverIPArg == "" {
		log.Fatalf("Server IP address must be provided using -a flag.")
	}

	// OS 시그널 처리 설정
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	// 2. 수집기들 등록
	// 나중에 메모리, 디스크 수집기 등을 여기에 추가하기만 하면 됩니다.
	cols := []collectors.Collector{
		collectors.NewCPUCollector(),
		collectors.NewMemoryCollector(),
		collectors.NewDiskCollector(),
	}

	app := &App{
		collectors: cols,
		agentID:    "", // 서버로부터 할당받을 예정
		agentIP:    *agentIPArg,
		serverIP:   *serverIPArg,
		hostname:   hostname,
	}

	for {
		select {
		case sig := <-sigChan:
			log.Printf("Received signal %v. Shutting down gracefully...", sig)
			return
		default:
			// 1. 서버에 연결
			log.Printf("Attempting to connect to server at %s...", app.serverIP)
			conn, err := grpc.NewClient(fmt.Sprintf("%s:50051", app.serverIP), grpc.WithTransportCredentials(insecure.NewCredentials()))
			if err != nil {
				log.Printf("Failed to connect to server: %v. Retrying in 5 seconds...", err)
				select {
				case <-sigChan:
					log.Println("Received signal during retry. Exiting...")
					return
				case <-time.After(5 * time.Second):
					continue
				}
			}
			defer conn.Close()

			app.client = pb.NewMetricsServiceClient(conn)

			err = app.run(sigChan)
			if err != nil {
				log.Printf("Agent disconnected: %v. Retrying in 5 seconds...", err)
				select {
				case <-sigChan:
					log.Println("Received signal during retry. Exiting...")
					return
				case <-time.After(5 * time.Second):
					continue
				}
			}
			log.Println("Agent gracefully shut down. Exiting.")
			return
		}
	}
}

func (app *App) run(sigChan <-chan os.Signal) error {
	// 컨텍스트로 취소 가능하게 만들기
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// 시그널 받으면 컨텍스트 취소
	go func() {
		<-sigChan
		log.Println("Received signal, canceling context...")
		cancel()
	}()

	stream, err := app.client.Monitor(ctx)
	if err != nil {
		return fmt.Errorf("could not open stream: %w", err)
	}

	// 3. 에이전트 등록 요청
	registerReq := &pb.AgentToServer{
		Event: &pb.AgentToServer_RegisterRequest{
			RegisterRequest: &pb.RegisterRequest{
				IpAddress: app.agentIP,
				Hostname:  app.hostname,
			},
		},
	}
	if err := stream.Send(registerReq); err != nil {
		return fmt.Errorf("failed to send registration request: %w", err)
	}

	// 4. 서버로부터 할당된 Agent ID 수신
	resp, err := stream.Recv()
	if err != nil {
		return fmt.Errorf("failed to receive registration response from server: %w", err)
	}

	registerResp := resp.GetRegisterResponse()
	if registerResp == nil {
		return fmt.Errorf("received unexpected message type during registration: %v", resp)
	}
	app.agentID = registerResp.GetAgentId() // Changed from Fprintf to direct assignment
	log.Printf("Assigned Agent ID: %s", app.agentID)

	// 5. 서버로부터 오는 요청을 받아 처리
	for {
		select {
		case <-ctx.Done():
			log.Println("Context canceled, shutting down...")
			return nil
		default:
			// 짧은 타임아웃으로 Recv 호출
			msg, err := stream.Recv()
			if err == io.EOF || status.Code(err) == codes.Canceled {
				log.Println("Server closed connection, agent shutting down.")
				return nil // 정상 종료
			}
			if err != nil {
				// 컨텍스트가 취소된 경우 정상 종료
				if ctx.Err() != nil {
					log.Println("Context canceled during receive, shutting down...")
					return nil
				}
				return fmt.Errorf("error receiving from server: %w", err)
			}

			if msg.GetMetricRequest() != nil {
				// 등록된 모든 수집기로부터 데이터를 수집하여 배치로 전송
				var allMetrics []*pb.Metric
				var allMetricSeries []*pb.MetricSeries

				for _, c := range app.collectors {
					// 컨텍스트 취소 확인
					if ctx.Err() != nil {
						log.Println("Context canceled during metric collection, shutting down...")
						return nil
					}

					metrics, metricSeries, err := c.Scrape()
					if err != nil {
						log.Printf("Failed to scrape metrics: %v", err)
						continue
					}

					// 에이전트 ID 설정하고 배치에 추가
					for _, metric := range metrics {
						metric.AgentId = app.agentID
						allMetrics = append(allMetrics, metric)
					}

					for _, series := range metricSeries {
						series.AgentId = app.agentID
						allMetricSeries = append(allMetricSeries, series)
					}
				}

				// 컨텍스트 취소 확인
				if ctx.Err() != nil {
					log.Println("Context canceled before sending metrics, shutting down...")
					return nil
				}

				// 모든 메트릭을 배치로 전송
				for _, metric := range allMetrics {
					metricReq := &pb.AgentToServer{
						Event: &pb.AgentToServer_Metric{Metric: metric},
					}
					if err := stream.Send(metricReq); err != nil {
						log.Printf("Failed to send metric: %v", err)
					}
				}

				for _, series := range allMetricSeries {
					seriesReq := &pb.AgentToServer{
						Event: &pb.AgentToServer_MetricSeries{MetricSeries: series},
					}
					if err := stream.Send(seriesReq); err != nil {
						log.Printf("Failed to send metric series: %v", err)
					}
				}

				if len(allMetrics) > 0 || len(allMetricSeries) > 0 {
					log.Printf("Sent batch: %d metrics, %d series", len(allMetrics), len(allMetricSeries))
				}
			}
		}
	}
}
