package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/srijanch0810/opspilot/opspilot-collector/internal/publisher"
)

var Registry = prometheus.NewRegistry()

func kafkaStats() (delivered, failed uint64, queueLen int) {
	p := publisher.GlobalKafkaProducer
	if p == nil {
		return 0, 0, 0
	}

	s := p.Stats()
	return s.Delivered, s.Failed, s.QueueLen
}

func Register() {

	Registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),

		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "opspilot_kafka_delivered_total",
			Help: "Events confirmed delivered by Kafka.",
		}, func() float64 {
			d, _, _ := kafkaStats()
			return float64(d)
		}),

		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Name: "opspilot_kafka_failed_total",
			Help: "Events Kafka reported as failed delivery.",
		}, func() float64 {
			_, f, _ := kafkaStats()
			return float64(f)
		}),

		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Name: "opspilot_kafka_queue_length",
			Help: "Messages waiting in the producer's local queue.",
		}, func() float64 {
			_, _, q := kafkaStats()
			return float64(q)
		}),
	)
}
