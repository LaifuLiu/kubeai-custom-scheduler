BINARY_NAME := kube-scheduler-custom
BUILD_DIR  := bin
CMD_PATH   := ./cmd/scheduler
CONFIG_FILE := config/scheduler-config.yaml
SECURE-PORT := 10260

.PHONY: all build run test tidy clean

all: build

## Build the custom scheduler binary into ./bin/
build:
	mkdir -p $(BUILD_DIR)
	go build -o $(BUILD_DIR)/$(BINARY_NAME) $(CMD_PATH)

## Run the custom scheduler locally with your config file
run: build
	./$(BUILD_DIR)/$(BINARY_NAME) --config=$(CONFIG_FILE) --secure-port=$(SECURE-PORT) -v=2

## Run unit tests across plugins and packages
test:
	go test -v ./...

## Sync and clean up go.mod / go.sum
tidy:
	go mod tidy

## Remove compiled binaries
clean:
	rm -rf $(BUILD_DIR)