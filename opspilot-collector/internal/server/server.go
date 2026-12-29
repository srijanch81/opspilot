package server

import (
	"fmt"
	"log"
	"net"

	"github.com/srijanch0810/opspilot/opspilot-collector/internal/service"
	"github.com/valyala/fasthttp"
)

func setRoutes(ctx *fasthttp.RequestCtx) {

	switch string(ctx.Method()) {
	case "POST":
		switch string(ctx.Path()) {
		case "/v1/telemetary/batch":
		case "/v1/telemetary/event":
		default:
			service.SendResponse(ctx, fasthttp.StatusNotFound, `{"status": "endpoint not available"}`)
		}
	case "GET":
		switch string(ctx.Path()) {
		case "/health/live":
			service.LiveHandler(ctx)
		case "/health/ready":
			service.ReadyHandler(ctx)
		case "/metrics":
			service.MetricsHandler(ctx)
		default:
			service.SendResponse(ctx, fasthttp.StatusNotFound, `{"status": "endpoint not available"}`)
		}
	default:
		service.SendResponse(ctx, fasthttp.StatusMethodNotAllowed, `{"status": "method not available"}`)
	}

}

func setCors(ctx *fasthttp.RequestCtx) {
	ctx.Response.Header.Set("Access-Control-Allow-Origin", "*")
	ctx.SetContentType("application/json")
}

func fastHttpHandler(ctx *fasthttp.RequestCtx) {
	setCors(ctx)
	setRoutes(ctx)
}

func NewServer(httpPort string) (*fasthttp.Server, error) {
	server := &fasthttp.Server{
		Handler:      fastHttpHandler,
		Name:         "opspilot-collector",
		Concurrency:  1000000,
		TCPKeepalive: true,
	}

	// Bind synchronously so port errors are returned to the caller.
	ln, err := net.Listen("tcp4", httpPort)
	if err != nil {
		return nil, fmt.Errorf("error while initializing server %w", err)
	}

	// Serve blocks until Shutdown, so run it in the background.
	go func() {
		if err := server.Serve(ln); err != nil {
			log.Printf("ERROR http server stopped: %v", err)
		}
	}()

	return server, nil
}
