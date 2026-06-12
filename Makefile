.PHONY: build run clean test

# 变量
BINARY_NAME=cmdb-informer
BUILD_DIR=build
MAIN_PATH=./cmd/main.go

# 构建
build:
	@echo "Building..."
	@mkdir -p $(BUILD_DIR)
	go build -o $(BUILD_DIR)/$(BINARY_NAME) $(MAIN_PATH)
	@echo "Build complete: $(BUILD_DIR)/$(BINARY_NAME)"

# 运行
run: build
	$(BUILD_DIR)/$(BINARY_NAME) -config config.yaml

# 清理
clean:
	@echo "Cleaning..."
	@rm -rf $(BUILD_DIR)
	@echo "Clean complete"

# 测试
test:
	go test ./... -v

# 代码检查
lint:
	golangci-lint run ./...

# Docker 构建
docker-build:
	docker build -t cmdb-informer:latest .

# 依赖整理
tidy:
	go mod tidy

# 显示依赖
deps:
	go mod graph
