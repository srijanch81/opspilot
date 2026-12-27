#BASE IMAGE
FROM golang:1.26.5-alpine AS builder 

WORKDIR /app 


#INSTALL DEPENDENCIES
RUN apk add --no-cache git ca-certificates build-base

#COPY dependency for docker layer cache
COPY go.mod go.sum ./
RUN go mod download 

#COPY application code.
COPY . .

#BUILD optimized production library
ARG TARGETOS=linux 
ARG TARGETARCH=amd64

ENV CGO_ENABLED=1

RUN GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
   go build \
   -tags musl \
   -trimpath \
   -ldflags="-s -w" \
   -o /app/bin/service \
   ./cmd/collector


# PRODUCTION 

FROM alpine:3.22

WORKDIR /app 

RUN apk add --no-cache ca-certificates tzdata \
   && addgroup -S appgroup \
   && adduser -S appuser -G appgroup 

# COPY COMPILED BINARY 
COPY --from=builder /app/bin/service /app/service 

## Set permision
RUN chown appuser:appgroup /app/service 

USER appuser 

EXPOSE 8080 

ENTRYPOINT [ "/app/service" ]