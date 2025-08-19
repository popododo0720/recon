package collectors

import (
	"log"
	"time"

	"github.com/shirou/gopsutil/v4/mem"
	pb "recon/metrics"
)

// memoryCollector는 메모리 사용률 메트릭을 수집합니다.
type memoryCollector struct{}

// NewMemoryCollector는 새로운 memoryCollector를 생성합니다.
func NewMemoryCollector() Collector {
	return &memoryCollector{}
}

// Scrape는 메모리 사용률을 수집하여 Metric protobuf 메시지로 반환합니다.
func (c *memoryCollector) Scrape() ([]*pb.Metric, []*pb.MetricSeries, error) {
	metrics := make([]*pb.Metric, 0)
	metricSeries := []*pb.MetricSeries{} // MetricSeries는 여기서 사용되지 않으므로 빈 슬라이스 반환
	now := time.Now().Unix()

	v, err := mem.VirtualMemory()
	if err != nil {
		log.Printf("Failed to get virtual memory info: %v", err)
	} else {
		// 메모리 사용률
		usage := v.UsedPercent / 100.0
		metrics = append(metrics, &pb.Metric{
			Name:      "memory_usage_percent",
			Value:     usage,
			Timestamp: now,
		})

		// 총 메모리 (GB)
		totalGB := float64(v.Total) / (1024 * 1024 * 1024)
		metrics = append(metrics, &pb.Metric{
			Name:      "memory_total_gb",
			Value:     totalGB,
			Timestamp: now,
		})

		// 사용 가능한 메모리 (GB)
		availableGB := float64(v.Available) / (1024 * 1024 * 1024)
		metrics = append(metrics, &pb.Metric{
			Name:      "memory_available_gb",
			Value:     availableGB,
			Timestamp: now,
		})
	}

	// Swap 메모리 메트릭
	swap, err := mem.SwapMemory()
	if err != nil {
		log.Printf("Failed to get swap memory info: %v", err)
	} else {
		metrics = append(metrics, &pb.Metric{
			Name:      "memory_swap_total_gb",
			Value:     float64(swap.Total) / (1024 * 1024 * 1024),
			Timestamp: now,
		})
		metrics = append(metrics, &pb.Metric{
			Name:      "memory_swap_used_gb",
			Value:     float64(swap.Used) / (1024 * 1024 * 1024),
			Timestamp: now,
		})
		metrics = append(metrics, &pb.Metric{
			Name:      "memory_swap_free_gb",
			Value:     float64(swap.Free) / (1024 * 1024 * 1024),
			Timestamp: now,
		})
		metrics = append(metrics, &pb.Metric{
			Name:      "memory_swap_percent",
			Value:     swap.UsedPercent / 100.0,
			Timestamp: now,
		})
	}

	return metrics, metricSeries, nil
}

