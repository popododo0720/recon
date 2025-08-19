package collectors

import (
	"log"
	"time"

	pb "recon/metrics"

	"github.com/shirou/gopsutil/v4/disk"
)

// diskCollector는 디스크 사용량 및 I/O 메트릭을 수집합니다.
type diskCollector struct{}

// NewDiskCollector는 새로운 diskCollector를 생성합니다.
func NewDiskCollector() Collector {
	return &diskCollector{}
}

// Scrape는 디스크 메트릭을 수집하여 Metric protobuf 메시지 슬라이스로 반환합니다.
func (c *diskCollector) Scrape() ([]*pb.Metric, []*pb.MetricSeries, error) {
	metrics := []*pb.Metric{}
	metricSeries := []*pb.MetricSeries{}
	now := time.Now().Unix()

	// 디스크 파티션 사용량
	partitions, err := disk.Partitions(false)
	if err != nil {
		log.Printf("Failed to get disk partitions: %v", err)
	} else {
		var usagePercentValues []*pb.LabeledValue
		var totalGBValues []*pb.LabeledValue
		var usedGBValues []*pb.LabeledValue
		var freeGBValues []*pb.LabeledValue

		for _, p := range partitions {
			usage, err := disk.Usage(p.Mountpoint)
			if err != nil {
				log.Printf("Failed to get disk usage for %s: %v", p.Mountpoint, err)
				continue
			}

			usagePercentValues = append(usagePercentValues, &pb.LabeledValue{
				Label: p.Mountpoint,
				Value: usage.UsedPercent / 100.0,
			})
			totalGBValues = append(totalGBValues, &pb.LabeledValue{
				Label: p.Mountpoint,
				Value: float64(usage.Total) / (1024 * 1024 * 1024),
			})
			usedGBValues = append(usedGBValues, &pb.LabeledValue{
				Label: p.Mountpoint,
				Value: float64(usage.Used) / (1024 * 1024 * 1024),
			})
			freeGBValues = append(freeGBValues, &pb.LabeledValue{
				Label: p.Mountpoint,
				Value: float64(usage.Free) / (1024 * 1024 * 1024),
			})
		}

		metricSeries = append(metricSeries, &pb.MetricSeries{
			Name:      "disk_usage_percent",
			Values:    usagePercentValues,
			Timestamp: now,
		})
		metricSeries = append(metricSeries, &pb.MetricSeries{
			Name:      "disk_total_gb",
			Values:    totalGBValues,
			Timestamp: now,
		})
		metricSeries = append(metricSeries, &pb.MetricSeries{
			Name:      "disk_used_gb",
			Values:    usedGBValues,
			Timestamp: now,
		})
		metricSeries = append(metricSeries, &pb.MetricSeries{
			Name:      "disk_free_gb",
			Values:    freeGBValues,
			Timestamp: now,
		})
	}

	// 디스크 I/O 카운터
	ioCounters, err := disk.IOCounters()
	if err != nil {
		log.Printf("Failed to get disk I/O counters: %v", err)
	} else {
		var readBytesValues []*pb.LabeledValue
		var writeBytesValues []*pb.LabeledValue
		var readOpsValues []*pb.LabeledValue
		var writeOpsValues []*pb.LabeledValue
		var ioTimeValues []*pb.LabeledValue

		for device, ioStat := range ioCounters {
			readBytesValues = append(readBytesValues, &pb.LabeledValue{
				Label: device,
				Value: float64(ioStat.ReadBytes),
			})
			writeBytesValues = append(writeBytesValues, &pb.LabeledValue{
				Label: device,
				Value: float64(ioStat.WriteBytes),
			})
			readOpsValues = append(readOpsValues, &pb.LabeledValue{
				Label: device,
				Value: float64(ioStat.ReadCount),
			})
			writeOpsValues = append(writeOpsValues, &pb.LabeledValue{
				Label: device,
				Value: float64(ioStat.WriteCount),
			})
			ioTimeValues = append(ioTimeValues, &pb.LabeledValue{
				Label: device,
				Value: float64(ioStat.IoTime) / 1000.0, // milliseconds to seconds
			})
		}

		metricSeries = append(metricSeries, &pb.MetricSeries{
			Name:      "disk_read_bytes_total",
			Values:    readBytesValues,
			Timestamp: now,
		})
		metricSeries = append(metricSeries, &pb.MetricSeries{
			Name:      "disk_write_bytes_total",
			Values:    writeBytesValues,
			Timestamp: now,
		})
		metricSeries = append(metricSeries, &pb.MetricSeries{
			Name:      "disk_read_ops_total",
			Values:    readOpsValues,
			Timestamp: now,
		})
		metricSeries = append(metricSeries, &pb.MetricSeries{
			Name:      "disk_write_ops_total",
			Values:    writeOpsValues,
			Timestamp: now,
		})
		metricSeries = append(metricSeries, &pb.MetricSeries{
			Name:      "disk_io_time_seconds_total",
			Values:    ioTimeValues,
			Timestamp: now,
		})
	}

	return metrics, metricSeries, nil
}
