package collectors

import pb "recon/metrics"

// Collector는 메트릭을 수집할 수 있는 모든 수집기의 약속(인터페이스)입니다.
type Collector interface {
	// Scrape는 메트릭을 수집하여 반환합니다.
	Scrape() ([]*pb.Metric, []*pb.MetricSeries, error)
}
