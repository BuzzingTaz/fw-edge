# Dockerfile used by compose to build an individual service.
# Copies sources to a go container, builds the binary, and then copies it to a minimal alpine image for execution.

# --- Build Stage ---
FROM golang:1.27-alpine AS builder

WORKDIR /app

# Install gcc and musl-dev for CGO (required by go-sqlite3)
RUN apk --no-cache add build-base

# Install the protobuf compiler, go protobuf and grpc plugins
RUN apk --no-cache add protobuf protobuf-dev

RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@latest \
    && go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest

ENV PATH="$PATH:$(go env GOPATH)/bin"

COPY go.mod go.sum ./
RUN go mod download

COPY proto/ ./proto/
COPY apps/video_inference_jetson/proto/ ./apps/video_inference_jetson/proto/

# Generate the Go and gRPC code.
RUN protoc \
    --go_out=. --go_opt=paths=source_relative \
    --go-grpc_out=. --go-grpc_opt=paths=source_relative \
    ./proto/engine.proto ./proto/telemetry.proto \
    ./apps/video_inference_jetson/proto/video.proto

# Copy the shared internal packages and the cmd directory
COPY internal/ ./internal/
COPY cmd/ ./cmd/

# Pass the name of the service we want to build
ARG SERVICE_NAME

# Build the specific binary statically (CGO needed for sqlite)
RUN CGO_ENABLED=1 GOOS=linux go build -o /bin/service ./cmd/${SERVICE_NAME}

# --- Run Stage ---
FROM alpine:latest
# util-linux provides nsenter so the resource monitor can run the host tegrastats binary.
RUN apk --no-cache add ca-certificates docker-cli docker-cli-compose util-linux

WORKDIR /root/

COPY --from=builder /bin/service .

CMD ["./service"]
