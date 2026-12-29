package service

import (
	"sync/atomic"

	"github.com/srijanch0810/opspilot/opspilot-collector/internal/publisher"
	"github.com/valyala/fasthttp"
)

var draining atomic.Bool

func LiveHandler(ctx *fasthttp.RequestCtx) {
	SendResponse(ctx, fasthttp.StatusOK, `{"status": "OK"}`)
}

func ReadyHandler(ctx *fasthttp.RequestCtx) {

	if draining.Load() {
		SendResponse(ctx, fasthttp.StatusServiceUnavailable, `{"status": "draining"}`)
		return
	}

	p := publisher.GlobalKafkaProducer
	if p == nil || !p.Healthy() {
		SendResponse(ctx, fasthttp.StatusServiceUnavailable, `{"status": "kafka down"}`)
		return
	}

	SendResponse(ctx, fasthttp.StatusOK, `{"status": "ready"}`)
}
