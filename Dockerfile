# 构建阶段
FROM golang:1.20-alpine AS builder

WORKDIR /app

# 安装 git（client-go 依赖）
RUN apk add --no-cache git

# 复制 go.mod 和 go.sum
COPY go.mod go.sum ./
RUN go mod download

# 复制源代码
COPY . .

# 构建
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -o /app/cmdb-informer ./cmd/main.go

# 运行阶段
FROM alpine:3.18

WORKDIR /app

# 安装 CA 证书（HTTPS 连接需要）
RUN apk add --no-cache ca-certificates tzdata

# 从构建阶段复制二进制
COPY --from=builder /app/cmdb-informer .

# 复制默认配置
COPY config.yaml .

# 暴露端口（健康检查、metrics）
EXPOSE 8080

# 运行
ENTRYPOINT ["./cmdb-informer"]
CMD ["-config", "config.yaml"]
