package collectors

import (
	"fmt"
	"log"
	"time"

	pb "recon/metrics"

	"github.com/shirou/gopsutil/v4/cpu"
)

// cpuCollector는 CPU 사용률 메트릭을 수집합니다.
type cpuCollector struct{}

// NewCPUCollector는 새로운 cpuCollector를 생성합니다.
func NewCPUCollector() Collector {
	return &cpuCollector{}
}

// Scrape는 CPU 사용률을 수집하여 Metric protobuf 메시지로 반환합니다.
func (c *cpuCollector) Scrape() ([]*pb.Metric, []*pb.MetricSeries, error) {
	metrics := []*pb.Metric{}
	metricSeries := []*pb.MetricSeries{}
	now := time.Now().Unix()

	// CPU 사용률 (전체 시스템)
	percentages, err := cpu.Percent(0, false)
	if err != nil {
		log.Printf("Failed to get overall CPU percentages: %v", err)
	} else {
		usage := percentages[0] / 100.0
		metrics = append(metrics, &pb.Metric{
			Name:      "cpu_usage_percent",
			Value:     usage,
			Timestamp: now,
		})
	}

	// CPU 코어별 사용률
	perCPUPercentages, err := cpu.Percent(0, true) // true for per-CPU
	if err != nil {
		log.Printf("Failed to get per-CPU percentages: %v", err)
	} else {
		var labeledValues []*pb.LabeledValue
		for i, p := range perCPUPercentages {
			labeledValues = append(labeledValues, &pb.LabeledValue{
				Label: fmt.Sprintf("cpu%d", i),
				Value: p / 100.0,
			})
		}
		metricSeries = append(metricSeries, &pb.MetricSeries{
			Name:      "cpu_usage_percent_per_core",
			Values:    labeledValues,
			Timestamp: now,
		})
	}

	// CPU 논리 코어 수
	logicalCores, err := cpu.Counts(true)
	if err != nil {
		log.Printf("Failed to get logical CPU counts: %v", err)
	} else {
		metrics = append(metrics, &pb.Metric{
			Name:      "cpu_logical_cores",
			Value:     float64(logicalCores),
			Timestamp: now,
		})
	}

	// CPU 물리 코어 수
	physicalCores, err := cpu.Counts(false)
	if err != nil {
		log.Printf("Failed to get physical CPU counts: %v", err)
	} else {
		metrics = append(metrics, &pb.Metric{
			Name:      "cpu_physical_cores",
			Value:     float64(physicalCores),
			Timestamp: now,
		})
	}

	return metrics, metricSeries, nil
}
