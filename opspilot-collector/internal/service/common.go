package service

import "github.com/valyala/fasthttp"

func SendResponse(ctx *fasthttp.RequestCtx, status int, body string) {
	ctx.SetStatusCode(status)
	ctx.SetBodyString(body)
}

func SetDraining() {
	draining.Store(true)
}
