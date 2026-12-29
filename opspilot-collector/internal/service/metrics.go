package service

import (
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/srijanch0810/opspilot/opspilot-collector/internal/metrics"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttpadaptor"
)

var metricsHandler = fasthttpadaptor.NewFastHTTPHandler(
	promhttp.HandlerFor(metrics.Registry, promhttp.HandlerOpts{}),
)

func MetricsHandler(ctx *fasthttp.RequestCtx) {
	metricsHandler(ctx)
}
