# Builds one Go process from this app: clientif, scheduler, compute, or benchmark.

FROM golang:1.27-alpine AS builder

WORKDIR /app

RUN apk --no-cache add protobuf protobuf-dev

RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@latest \
    && go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

ENV PATH="$PATH:$(go env GOPATH)/bin"

COPY go.mod go.sum ./
RUN go mod download

COPY proto/ ./proto/
COPY apps/video_inference_dqn/proto/ ./apps/video_inference_dqn/proto/
RUN protoc \
    --go_out=. --go_opt=paths=source_relative \
    --go-grpc_out=. --go-grpc_opt=paths=source_relative \
    ./proto/engine.proto ./proto/telemetry.proto \
    ./apps/video_inference_dqn/proto/fw.proto \
    ./apps/video_inference_dqn/proto/inference.proto

COPY internal/ ./internal/
COPY apps/video_inference_dqn/ ./apps/video_inference_dqn/

ARG SERVICE_NAME

RUN CGO_ENABLED=0 GOOS=linux go build -o /bin/service ./apps/video_inference_dqn/${SERVICE_NAME}

FROM alpine:latest

WORKDIR /app

COPY --from=builder /bin/service /usr/local/bin/service

CMD ["service"]
